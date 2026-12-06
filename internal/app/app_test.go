package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	lexutil "github.com/bluesky-social/indigo/lex/util"
	"github.com/coder/websocket"
	"github.com/fxamacker/cbor/v2"

	"labelview/internal/app"
	"labelview/internal/store"
)

const (
	labelerDID    = "did:plc:labeler"
	otherDID      = "did:plc:other"
	thirdDID      = "did:plc:third"
	newcomerDID   = "did:plc:newcomer"
	standaloneDID = "did:plc:standalone"

	streamPath   = "/xrpc/community.labeler.sync.subscribeLabelers"
	registryPath = "/xrpc/community.labeler.sync.getLabelers"

	// With BootstrapEvents 25 the first subscription starts at cursor
	// max(0, retention_floor-1, head-25) = 975: 970 pre-retention and five
	// retained-but-skipped sequences.
	relayHead  = 1000
	relayFloor = 970
)

// Registry snapshots the fake relay serves. Run two drops did:plc:other and
// refreshes did:plc:labeler, proving the snapshot replaces stored state.
const (
	currentLabeler = `{"did":"did:plc:labeler","endpoint":"labeler.example","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-02-01T00:00:00Z","source":"directory","enabled":true,"last_upstream_seq":500,"declarations":["app.bsky.labeler.service"]}`
	movedLabeler   = `{"did":"did:plc:labeler","endpoint":"labeler.example","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-03-01T00:00:00Z","source":"directory","enabled":true,"last_upstream_seq":600,"declarations":["app.bsky.labeler.service"]}`
	otherLabeler   = `{"did":"did:plc:other","endpoint":"other.example","createdAt":"2026-01-02T00:00:00Z","enabled":true,"last_upstream_seq":null,"declarations":[]}`
	thirdLabeler   = `{"did":"did:plc:third","endpoint":"third.example","createdAt":"2026-01-03T00:00:00Z","enabled":false,"last_upstream_seq":9,"declarations":["app.bsky.labeler.service","town.delve.labeler.service"]}`
)

var (
	spamLabel = map[string]any{
		"src": labelerDID, "uri": "at://did:plc:subject/app.bsky.feed.post/abc",
		"cid": "bafyreig", "val": "spam", "neg": true, "ver": 1,
		"cts": "2026-11-28T03:00:00Z", "exp": "2026-12-28T03:00:00Z",
		"sig": []byte{1, 2, 3, 4},
	}
	impersonationLabel = map[string]any{
		"src": labelerDID, "uri": "did:plc:subject2",
		"val": "impersonation", "cts": "2026-11-28T02:59:00Z",
	}
	scamLabel = map[string]any{
		"src": labelerDID, "uri": "did:plc:subject3",
		"val": "scam", "cts": "2026-11-28T03:00:30Z",
	}
	goreLabel = map[string]any{
		"src": labelerDID, "uri": "did:plc:subject4",
		"val": "gore", "neg": true, "cts": "2026-11-28T03:10:00Z",
	}
	threatLabel = map[string]any{
		// A fractional second beyond nanosecond precision: the response keeps
		// the nanosecond instant while the raw CBOR keeps the original text.
		"src": labelerDID, "uri": "did:plc:subject5",
		"val": "threat", "cts": "2026-11-28T03:20:00.1234567895Z",
	}
	trollLabel = map[string]any{
		"src": otherDID, "uri": "did:plc:trollsubject",
		"val": "troll", "cts": "2026-11-28T03:05:00Z",
	}

	// spamRaw is the exact CBOR the relay sends for the spam label; the
	// mirror must store and serve those very bytes.
	spamRaw = mustCBOR(spamLabel)

	// The declaration record has an unknown field and keys out of
	// deterministic order; storage must keep the original bytes.
	declarationRecord = cbor.RawMessage{0xa2, 0x61, 'z', 0x01, 0x61, 'a', 0x02}

	quietLogger = newQuietLogger()
)

func mustCBOR(value any) cbor.RawMessage {
	encoded, err := cbor.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}

type fakeRelay struct {
	t *testing.T

	mu            sync.Mutex
	run           int
	healthCalls   int
	registryCalls int
	subscribers   []string
	// delisted is closed once run two's registry refresh has dropped the
	// stream-discovered labelers, releasing the replayed stale declaration.
	delisted chan struct{}
}

func (fake *fakeRelay) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	switch request.URL.Path {
	case "/_health":
		fake.mu.Lock()
		fake.healthCalls++
		fake.mu.Unlock()
		_, _ = writer.Write([]byte(`{"head_seq":1000,"retention_floor":970}`))
	case registryPath:
		cursor := request.URL.Query().Get("cursor")
		fake.mu.Lock()
		fake.registryCalls++
		run := fake.run
		fake.mu.Unlock()
		var page string
		switch cursor {
		case "":
			if run == 2 {
				page = `{"labelers":[` + movedLabeler + `,` + thirdLabeler + `],"cursor":22}`
			} else {
				page = `{"labelers":[` + currentLabeler + `,` + otherLabeler + `],"cursor":22}`
			}
		case "22":
			if run == 2 {
				page = `{"labelers":[]}`
			} else {
				page = `{"labelers":[` + thirdLabeler + `]}`
			}
		default:
			fake.t.Errorf("unexpected registry cursor %q", cursor)
			http.Error(writer, "unexpected registry cursor", http.StatusBadRequest)
			return
		}
		_, _ = writer.Write([]byte(page))
	case streamPath:
		fake.mu.Lock()
		fake.subscribers = append(fake.subscribers, request.URL.Query().Get("cursor"))
		attempt := len(fake.subscribers)
		fake.mu.Unlock()
		connection, err := websocket.Accept(writer, request, nil)
		if err != nil {
			fake.t.Errorf("accept websocket: %v", err)
			return
		}
		defer connection.CloseNow()
		switch attempt {
		case 1:
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 980, "src": labelerDID, "upstreamSeq": 5000,
				"labels": []any{spamRaw, impersonationLabel},
			})
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 981, "src": labelerDID, "upstreamSeq": 5001,
				"labels": []map[string]any{scamLabel},
			})
			// Drop the connection mid-stream; the client must reconnect and replay.
			if err := connection.Close(websocket.StatusNormalClosure, ""); err != nil {
				fake.t.Errorf("close first stream connection: %v", err)
			}
		case 2:
			// Frame 981 was applied before the disconnect; replaying it must not
			// store duplicate events.
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 981, "src": labelerDID, "upstreamSeq": 5001,
				"labels": []map[string]any{scamLabel},
			})
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 982, "src": otherDID, "upstreamSeq": 5002,
				"labels": []map[string]any{trollLabel},
			})
			// A deterministically malformed batch: the label entry is not a
			// label object. The stream must quarantine it and continue.
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 983, "src": labelerDID, "upstreamSeq": 5003,
				"labels": []any{5},
			})
			// An unknown extension message type is ignored safely.
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#mystery"}, map[string]any{"seq": 984})
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#info"}, map[string]any{
				"name": "OutdatedCursor", "message": "the requested cursor is no longer available",
			})
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 985, "src": labelerDID, "upstreamSeq": 5004,
				"labels": []map[string]any{goreLabel},
			})
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#service"}, map[string]any{
				"seq": 986, "src": labelerDID, "op": "create",
				"collection": "app.bsky.labeler.service", "record": declarationRecord,
			})
			// A declaration for a labeler absent from the registry snapshot:
			// discovery must handle it promptly.
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#service"}, map[string]any{
				"seq": 987, "src": newcomerDID, "op": "create",
				"collection": "app.bsky.labeler.service", "record": map[string]any{},
			})
			holdOpen(connection)
		case 3:
			// Wait for run two's authoritative snapshot to delist the
			// stream-discovered labeler before replaying its stale declaration.
			select {
			case <-fake.delisted:
			case <-time.After(15 * time.Second):
				fake.t.Errorf("run 2 did not delist the newcomer in time")
				return
			}
			// A declaration for a brand new labeler, discovered from the
			// stream without any registry entry.
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#service"}, map[string]any{
				"seq": 988, "src": standaloneDID, "op": "create",
				"collection": "app.bsky.labeler.service", "record": map[string]any{},
			})
			// A stale replay of the delisted labeler's declaration must not
			// resurrect it over the newer authoritative snapshot.
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#service"}, map[string]any{
				"seq": 989, "src": newcomerDID, "op": "create",
				"collection": "app.bsky.labeler.service", "record": map[string]any{},
			})
			writeFrame(fake.t, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 990, "src": labelerDID, "upstreamSeq": 6000,
				"labels": []map[string]any{threatLabel},
			})
			holdOpen(connection)
		default:
			fake.t.Errorf("unexpected subscription attempt %d", attempt)
		}
	default:
		http.NotFound(writer, request)
	}
}

// holdOpen keeps the connection served until the client disconnects.
func holdOpen(connection *websocket.Conn) {
	for {
		if _, _, err := connection.Read(context.Background()); err != nil {
			return
		}
	}
}

func writeFrame(t *testing.T, connection *websocket.Conn, header, body any) {
	t.Helper()
	encodedHeader, err := cbor.Marshal(header)
	if err != nil {
		t.Errorf("marshal frame header: %v", err)
		return
	}
	encodedBody, err := cbor.Marshal(body)
	if err != nil {
		t.Errorf("marshal frame body: %v", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := connection.Write(ctx, websocket.MessageBinary, append(encodedHeader, encodedBody...)); err != nil {
		t.Errorf("write relay frame: %v", err)
	}
}

func newQuietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type apiHealth struct {
	Status          string  `json:"status"`
	Cursor          int64   `json:"cursor"`
	GapCount        int64   `json:"gapCount"`
	QuarantineCount int64   `json:"quarantineCount"`
	LastFrameAt     *string `json:"lastFrameAt"`
	LastGap         *struct {
		FromSequence int64  `json:"fromSequence"`
		ToSequence   int64  `json:"toSequence"`
		Reason       string `json:"reason"`
	} `json:"lastGap"`
}

type apiLabeler struct {
	DID             string     `json:"did"`
	Endpoint        string     `json:"endpoint"`
	Source          string     `json:"source"`
	Enabled         bool       `json:"enabled"`
	CreatedAt       *time.Time `json:"createdAt"`
	UpdatedAt       *time.Time `json:"updatedAt"`
	LastUpstreamSeq *int64     `json:"lastUpstreamSeq"`
	Declarations    []string   `json:"declarations"`
}

type apiEvent struct {
	ID               int64            `json:"id"`
	Sequence         int64            `json:"sequence"`
	UpstreamSequence int64            `json:"upstreamSequence"`
	BatchPosition    int              `json:"batchPosition"`
	SubjectURI       string           `json:"subjectUri"`
	SubjectCID       string           `json:"subjectCid"`
	Value            string           `json:"value"`
	Negated          bool             `json:"negated"`
	CreatedAt        time.Time        `json:"createdAt"`
	ReceivedAt       time.Time        `json:"receivedAt"`
	ExpiresAt        *time.Time       `json:"expiresAt"`
	Signature        lexutil.LexBytes `json:"signature"`
	RawLabel         lexutil.LexBytes `json:"rawLabel"`
}

type apiEventsPage struct {
	Events []apiEvent `json:"events"`
	Cursor string     `json:"cursor"`
}

type apiRegistry struct {
	Labelers []apiLabeler `json:"labelers"`
	Cursor   string       `json:"cursor"`
}

func TestRunEndToEnd(t *testing.T) {
	ctx := context.Background()
	databasePath := filepath.Join(t.TempDir(), "labels.db")
	startedAt := time.Now()

	fake := &fakeRelay{t: t, delisted: make(chan struct{})}
	relayServer := httptest.NewServer(fake)
	t.Cleanup(relayServer.Close)

	// Run one: bootstrap a fresh database, ingest frames across a mid-stream
	// disconnect, a quarantined poison batch and an unknown message type, and
	// read the live public XRPC surface.
	apiBase, cancelRun, runDone := startRun(t, relayServer.URL, databasePath)
	var health apiHealth
	waitFor(t, "first run to ingest through the reconnect and quarantine", func() bool {
		getJSON(t, apiBase, "/healthz", &health)
		return health.Cursor == 987 && health.GapCount == 3 &&
			health.QuarantineCount == 1 &&
			health.LastGap != nil && health.LastGap.Reason == "OutdatedCursor" &&
			health.LastGap.FromSequence == 983 && health.LastGap.ToSequence == 985
	})

	var registry apiRegistry
	// The registry snapshot lists three labelers; the stream declaration at
	// 987 adds did:plc:newcomer after the snapshot has already applied (the
	// mid-stream disconnect guarantees the snapshot lands first), so the
	// standalone declaration is visible in the registry view immediately.
	waitFor(t, "first registry snapshot", func() bool {
		getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabelers", &registry)
		return len(registry.Labelers) == 4
	})
	if dids := labelerDIDs(registry); !reflect.DeepEqual(dids,
		[]string{labelerDID, newcomerDID, otherDID, thirdDID}) {
		t.Fatalf("first registry = %v", dids)
	}

	// Walk the registry across two XRPC pages.
	pageOne := apiRegistry{}
	getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabelers?limit=2", &pageOne)
	if len(pageOne.Labelers) != 2 || pageOne.Labelers[0].DID != labelerDID ||
		pageOne.Labelers[1].DID != newcomerDID || pageOne.Cursor == "" {
		t.Fatalf("first registry page = %+v", pageOne)
	}
	pageTwo := apiRegistry{}
	getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabelers?limit=2&cursor="+url.QueryEscape(pageOne.Cursor), &pageTwo)
	if len(pageTwo.Labelers) != 2 || pageTwo.Labelers[0].DID != otherDID ||
		pageTwo.Labelers[1].DID != thirdDID || pageTwo.Cursor != "" {
		t.Fatalf("second registry page = %+v", pageTwo)
	}

	// A standalone declaration from the stream promptly records a backfill
	// origin (did:plc:newcomer declared at 987). Origin discovery is
	// independent of registry refresh timing, so this is race-free.
	var originPage struct {
		Origins []struct {
			DID             string `json:"did"`
			Status          string `json:"status"`
			DiscoverySource string `json:"discoverySource"`
			HistoryBasis    string `json:"historyBasis"`
		} `json:"origins"`
	}
	waitFor(t, "standalone declaration to record a backfill origin", func() bool {
		getJSON(t, apiBase, "/xrpc/town.aly.labelview.getOriginBackfill?origin="+url.QueryEscape(newcomerDID), &originPage)
		return len(originPage.Origins) == 1 && originPage.Origins[0].DiscoverySource == "declaration" &&
			originPage.Origins[0].HistoryBasis == "unknown"
	})

	// Paginate events while the service is live.
	eventsPath := "/xrpc/town.aly.labelview.getLabelerEvents?labeler=" + url.QueryEscape(labelerDID)
	first := apiEventsPage{}
	getJSON(t, apiBase, eventsPath+"&limit=2", &first)
	if len(first.Events) != 2 || first.Events[0].Value != "gore" || first.Events[1].Value != "scam" || first.Cursor == "" {
		t.Fatalf("first events page = %+v", first)
	}
	rest := apiEventsPage{}
	getJSON(t, apiBase, eventsPath+"&limit=10&cursor="+url.QueryEscape(first.Cursor), &rest)
	if len(rest.Events) != 2 || rest.Events[0].Value != "spam" || rest.Events[1].Value != "impersonation" || rest.Cursor != "" {
		t.Fatalf("second events page = %+v", rest)
	}
	stopRun(t, cancelRun, runDone)

	// Run two: restart on the same database. The relay serves an updated
	// registry snapshot that drops did:plc:other and any stream-discovered
	// labeler it does not list.
	fake.mu.Lock()
	fake.run = 2
	fake.mu.Unlock()
	apiBase, cancelRun, runDone = startRun(t, relayServer.URL, databasePath)

	registry = apiRegistry{}
	waitFor(t, "second registry snapshot to replace the first", func() bool {
		getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabelers", &registry)
		return len(registry.Labelers) == 2 && registry.Labelers[0].DID == labelerDID &&
			registry.Labelers[1].DID == thirdDID
	})
	updated := registry.Labelers[0]
	if updated.LastUpstreamSeq == nil || *updated.LastUpstreamSeq != 600 ||
		updated.UpdatedAt == nil || !updated.UpdatedAt.Equal(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) ||
		len(updated.Declarations) != 1 || updated.Declarations[0] != "app.bsky.labeler.service" {
		t.Fatalf("second snapshot did not refresh the labeler: %+v", updated)
	}

	// A single-labeler lookup reflects the replaced snapshot too.
	var looked struct {
		Labeler apiLabeler `json:"labeler"`
	}
	getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabeler?labeler="+url.QueryEscape(labelerDID), &looked)
	if looked.Labeler.DID != labelerDID || !looked.Labeler.Enabled ||
		looked.Labeler.LastUpstreamSeq == nil || *looked.Labeler.LastUpstreamSeq != 600 ||
		looked.Labeler.UpdatedAt == nil {
		t.Fatalf("getLabeler lookup = %+v", looked.Labeler)
	}
	if status, name := getXRPCError(t, apiBase, "/xrpc/town.aly.labelview.getLabeler?labeler="+url.QueryEscape(otherDID)); status != http.StatusNotFound || name != "LabelerNotFound" {
		t.Fatalf("removed labeler lookup = %d %s", status, name)
	}
	// The delisted labeler's events remain readable: provenance survives
	// delisting.
	trolls := apiEventsPage{}
	getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabelerEvents?labeler="+url.QueryEscape(otherDID), &trolls)
	if len(trolls.Events) != 1 || trolls.Events[0].Value != "troll" || trolls.Events[0].Sequence != 982 {
		t.Fatalf("delisted labeler's events = %+v", trolls.Events)
	}
	if status, name := getXRPCError(t, apiBase, "/xrpc/com.atproto.sync.getBlob"); status != http.StatusNotFound || name != "MethodNotFound" {
		t.Fatalf("unknown XRPC method = %d %s", status, name)
	}

	// The delisted stream-discovered labeler stays gone, which releases the
	// replay of its stale declaration in the next subscription.
	waitFor(t, "run 2 to tombstone the stream-discovered labeler", func() bool {
		status, name := getXRPCError(t, apiBase, "/xrpc/town.aly.labelview.getLabeler?labeler="+url.QueryEscape(newcomerDID))
		return status == http.StatusNotFound && name == "LabelerNotFound"
	})
	close(fake.delisted)

	health = apiHealth{}
	waitFor(t, "restarted run to ingest through the stale declaration replay", func() bool {
		getJSON(t, apiBase, "/healthz", &health)
		return health.Cursor == 990
	})

	// The stale replay must not resurrect the delisted labeler, and its
	// declaration event must still be recorded (provenance).
	if status, name := getXRPCError(t, apiBase, "/xrpc/town.aly.labelview.getLabeler?labeler="+url.QueryEscape(newcomerDID)); status != http.StatusNotFound || name != "LabelerNotFound" {
		t.Fatalf("stale declaration resurrected the labeler: %d %s", status, name)
	}
	// A brand-new standalone declaration is discovered promptly from the
	// stream alone.
	looked = struct {
		Labeler apiLabeler `json:"labeler"`
	}{}
	getJSON(t, apiBase, "/xrpc/town.aly.labelview.getLabeler?labeler="+url.QueryEscape(standaloneDID), &looked)
	if looked.Labeler.DID != standaloneDID || !looked.Labeler.Enabled || looked.Labeler.Source != "stream" {
		t.Fatalf("standalone labeler = %+v", looked.Labeler)
	}

	page := apiEventsPage{}
	getJSON(t, apiBase, eventsPath, &page)
	values := make([]string, 0, len(page.Events))
	for _, event := range page.Events {
		values = append(values, event.Value)
	}
	if want := []string{"threat", "gore", "scam", "spam", "impersonation"}; !reflect.DeepEqual(values, want) {
		t.Fatalf("events after restart = %v, want %v (replays and quarantine must not duplicate or drop)", values, want)
	}
	if page.Cursor != "" {
		t.Fatalf("unexpected continuation cursor %q", page.Cursor)
	}
	var spam, threat apiEvent
	for _, event := range page.Events {
		if event.Value == "spam" {
			spam = event
		}
		if event.Value == "threat" {
			threat = event
		}
	}
	if spam.Sequence != 980 || spam.UpstreamSequence != 5000 || spam.BatchPosition != 0 ||
		!spam.Negated || spam.SubjectURI != "at://did:plc:subject/app.bsky.feed.post/abc" ||
		spam.SubjectCID != "bafyreig" || spam.ExpiresAt == nil ||
		!spam.ExpiresAt.Equal(time.Date(2026, 12, 28, 3, 0, 0, 0, time.UTC)) ||
		!bytes.Equal(spam.Signature, []byte{1, 2, 3, 4}) ||
		!spam.CreatedAt.Equal(time.Date(2026, 11, 28, 3, 0, 0, 0, time.UTC)) ||
		spam.ReceivedAt.Before(startedAt) {
		t.Fatalf("label fields did not survive the round trip: %+v", spam)
	}
	// The exact original CBOR is served back for verification, including the
	// unknown version field and the negation.
	if !bytes.Equal(spam.RawLabel, spamRaw) {
		t.Fatalf("raw label bytes changed: %x != %x", spam.RawLabel, spamRaw)
	}
	// Sub-microsecond fractions are truncated in the indexed datetime field
	// while preserved verbatim in the raw CBOR label.
	if !threat.CreatedAt.Equal(time.Date(2026, 11, 28, 3, 20, 0, 123456000, time.UTC)) {
		t.Fatalf("threat createdAt = %v", threat.CreatedAt)
	}
	if threat.RawLabel == nil || !bytes.Contains(threat.RawLabel, []byte("1234567895")) {
		t.Fatalf("threat raw label lost the original fraction text: %x", threat.RawLabel)
	}
	stopRun(t, cancelRun, runDone)

	// The restart resumed the stored cursor: one bootstrap, three subscriptions.
	fake.mu.Lock()
	healthCalls, registryCalls, subscribers := fake.healthCalls, fake.registryCalls, fake.subscribers
	fake.mu.Unlock()
	if healthCalls != 1 {
		t.Fatalf("bootstrap health calls = %d, want 1", healthCalls)
	}
	if registryCalls != 4 {
		t.Fatalf("registry page requests = %d, want 4", registryCalls)
	}
	if want := []string{"975", "981", "987"}; !reflect.DeepEqual(subscribers, want) {
		t.Fatalf("subscription cursors = %v, want %v", subscribers, want)
	}

	// White-box verification of what the wired service persisted.
	db, err := store.Open(ctx, databasePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	state, err := db.State(ctx)
	if err != nil || state.Cursor != 990 || state.LastFrameAt.IsZero() ||
		state.GapCount != 3 || state.QuarantineCount != 1 {
		t.Fatalf("final state = %+v, %v", state, err)
	}
	gaps, err := db.ListGaps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantGaps := map[[2]int64]string{
		{0, 970}:   "PreRetentionHistory",
		{969, 976}: "RetainedButSkipped",
		{983, 985}: "OutdatedCursor",
	}
	if len(gaps) != len(wantGaps) {
		t.Fatalf("stored gaps = %+v", gaps)
	}
	for _, gap := range gaps {
		if wantGaps[[2]int64{gap.FromSequence, gap.ToSequence}] != gap.Reason {
			t.Fatalf("stored gap = %+v", gap)
		}
	}
	quarantined, err := db.ListQuarantinedFrames(ctx)
	if err != nil || len(quarantined) != 1 || quarantined[0].Sequence != 983 ||
		!strings.HasPrefix(quarantined[0].Reason, "UndecodableLabel") ||
		len(quarantined[0].Raw) == 0 {
		t.Fatalf("stored quarantine = %+v, %v", quarantined, err)
	}
	var quarantinedWire struct {
		Seq    int64 `cbor:"seq"`
		Labels []any `cbor:"labels"`
	}
	if err := cbor.Unmarshal(quarantined[0].Raw, &quarantinedWire); err != nil || quarantinedWire.Seq != 983 {
		t.Fatalf("quarantined raw does not decode: %v, %+v", err, quarantinedWire)
	}

	labelers, err := db.ListLabelers(ctx, store.LabelerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(labelers.Labelers) != 3 || labelers.Labelers[0].DID != labelerDID ||
		labelers.Labelers[1].DID != standaloneDID || labelers.Labelers[2].DID != thirdDID {
		t.Fatalf("stored registry = %+v", labelers)
	}
	third := labelers.Labelers[2]
	if third.Enabled || !third.UpdatedAt.IsZero() ||
		len(third.Declarations) != 2 || third.Declarations[1] != "town.delve.labeler.service" {
		t.Fatalf("third labeler did not round trip: %+v", third)
	}
	delisted, err := db.ListDelistedLabelers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	delistedDIDs := make([]string, 0, len(delisted))
	for _, entry := range delisted {
		delistedDIDs = append(delistedDIDs, entry.DID)
	}
	if !reflect.DeepEqual(delistedDIDs, []string{newcomerDID, otherDID}) {
		t.Fatalf("tombstoned labelers = %v", delistedDIDs)
	}

	services, err := db.ListServiceEvents(ctx)
	if err != nil || len(services) != 4 {
		t.Fatalf("stored service events = %+v, %v", services, err)
	}
	service := services[0]
	if service.Sequence != 986 || service.LabelerDID != labelerDID || service.Operation != "create" ||
		service.Collection != "app.bsky.labeler.service" || !bytes.Equal(service.Record, declarationRecord) ||
		service.ReceivedAt.Before(startedAt) {
		t.Fatalf("declaration record changed in storage: %+v", service)
	}
	for _, entry := range services[1:] {
		if entry.Operation != "create" || entry.Collection != "app.bsky.labeler.service" {
			t.Fatalf("unexpected declaration: %+v", entry)
		}
	}

	// Discovery recorded backfill origins for every registry entry plus the
	// stream declarations, with provenance.
	origins, err := db.ListAllOrigins(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byDID := map[string]store.Origin{}
	for _, entry := range origins {
		byDID[entry.DID] = entry
	}
	if len(origins) != 5 {
		t.Fatalf("stored origins = %v", byDID)
	}
	if entry := byDID[labelerDID]; entry.DiscoverySource != "registry" || entry.Endpoint != "labeler.example" {
		t.Fatalf("registry origin = %+v", entry)
	}
	if entry := byDID[newcomerDID]; entry.DiscoverySource != "declaration" {
		t.Fatalf("declaration origin = %+v", entry)
	}
	if entry := byDID[standaloneDID]; entry.DiscoverySource != "declaration" {
		t.Fatalf("standalone origin = %+v", entry)
	}

	// The database is bound to the relay: another relay must be refused.
	err = app.Run(ctx, app.Config{
		RelayURL: "http://mismatch.example", DatabasePath: databasePath, Logger: quietLogger,
	})
	if !errors.Is(err, store.ErrRelayMismatch) {
		t.Fatalf("mismatched relay error = %v", err)
	}
}

// TestRunExitsOnFatalRelayErrorWithBackfillEnabled verifies that a fatal relay
// error cancels the backfill engine and exits promptly instead of deadlocking.
func TestRunExitsOnFatalRelayErrorWithBackfillEnabled(t *testing.T) {
	ctx := context.Background()
	databasePath := filepath.Join(t.TempDir(), "fatal.db")

	relayServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case registryPath:
			_, _ = writer.Write([]byte(`{"labelers":[]}`))
		case streamPath:
			connection, err := websocket.Accept(writer, request, nil)
			if err != nil {
				t.Errorf("accept websocket: %v", err)
				return
			}
			defer connection.CloseNow()
			writeFrame(t, connection, map[string]any{"op": -1}, map[string]any{
				"error": "FutureCursor", "message": "cursor is ahead of head",
			})
		default:
			http.NotFound(writer, request)
		}
	}))
	t.Cleanup(relayServer.Close)

	// Seed a durable cursor so FutureCursor is fatal (not a fresh bootstrap).
	db, err := store.Open(ctx, databasePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, relayServer.URL); err != nil {
		t.Fatal(err)
	}
	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence:   10,
		ReceivedAt: time.Now(),
		Service:    &store.Service{LabelerDID: labelerDID, Operation: "delete", Collection: "app.bsky.labeler.service"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- app.Run(ctx, app.Config{
			RelayURL:        relayServer.URL,
			DatabasePath:    databasePath,
			Listener:        listener,
			BackfillEnabled: true,
			BackfillWorkers: 1,
			BackfillRevisit: time.Second,
			Logger:          quietLogger,
		})
	}()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "FutureCursor") {
			t.Fatalf("app.Run error = %v, want FutureCursor", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("app.Run deadlocked waiting for backfill after fatal relay error")
	}
}

// TestRunRejectsInvalidBackfillConfig verifies that invalid backfill settings
// and collection NSIDs fail fast at startup instead of silently disabling backfill.
func TestRunRejectsInvalidBackfillConfig(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		config app.Config
	}{
		{
			name: "invalid resolver URL",
			config: app.Config{
				RelayURL:        "http://relay.example",
				DatabasePath:    filepath.Join(t.TempDir(), "a.db"),
				BackfillEnabled: true,
				DIDResolverURL:  "ftp://bad.example",
				Logger:          quietLogger,
			},
		},
		{
			name: "invalid slingshot URL",
			config: app.Config{
				RelayURL:        "http://relay.example",
				DatabasePath:    filepath.Join(t.TempDir(), "slingshot.db"),
				BackfillEnabled: true,
				SlingshotURL:    "https://slingshot.example?bad=1",
				Logger:          quietLogger,
			},
		},
		{
			name: "negative max origins",
			config: app.Config{
				RelayURL:           "http://relay.example",
				DatabasePath:       filepath.Join(t.TempDir(), "b.db"),
				BackfillEnabled:    true,
				BackfillMaxOrigins: -1,
				Logger:             quietLogger,
			},
		},
		{
			name: "invalid collection NSID",
			config: app.Config{
				RelayURL:            "http://relay.example",
				DatabasePath:        filepath.Join(t.TempDir(), "c.db"),
				BackfillCollections: []string{"not a valid nsid"},
				Logger:              quietLogger,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := app.Run(ctx, tc.config); err == nil {
				t.Fatalf("expected startup error for %s", tc.name)
			}
		})
	}
}

func labelerDIDs(registry apiRegistry) []string {
	dids := make([]string, 0, len(registry.Labelers))
	for _, labeler := range registry.Labelers {
		dids = append(dids, labeler.DID)
	}
	return dids
}

func startRun(t *testing.T, relayURL, databasePath string) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- app.Run(runCtx, app.Config{
			RelayURL:     relayURL,
			DatabasePath: databasePath,
			Listener:     listener,
			// Bootstrap from 25 events behind the head, past the floor.
			BootstrapEvents: 25,
			Logger:          quietLogger,
			// Backfill stays off in the relay e2e test; its own package tests
			// drive the origin engine deterministically.
			BackfillEnabled: false,
		})
	}()
	return "http://" + listener.Addr().String(), cancel, done
}

func stopRun(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v after cancellation", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run did not shut down gracefully")
	}
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func getJSON(t *testing.T, baseURL, path string, destination any) {
	t.Helper()
	response, err := http.Get(baseURL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = HTTP %d", path, response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(destination); err != nil {
		t.Fatalf("decode GET %s: %v", path, err)
	}
}

// getXRPCError reads a failed XRPC request and returns its status and error name.
func getXRPCError(t *testing.T, baseURL, path string) (int, string) {
	t.Helper()
	response, err := http.Get(baseURL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer response.Body.Close()
	var body struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode GET %s: %v", path, err)
	}
	return response.StatusCode, body.Error
}
