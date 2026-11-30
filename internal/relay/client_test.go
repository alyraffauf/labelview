package relay

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/fxamacker/cbor/v2"
)

type testSink struct {
	cursor      *int64
	labels      []Labels
	services    []Service
	gaps        []Gap
	registry    RegistrySnapshot
	quarantined []Quarantined
	rejectSeq   int64
}

func (sink *testSink) Cursor(context.Context) (*int64, error) { return sink.cursor, nil }

func (sink *testSink) ApplyLabels(_ context.Context, frame Labels) error {
	if sink.rejectSeq != 0 && frame.Seq == sink.rejectSeq {
		return &RejectedFrame{Reason: "TestRejection: deterministically malformed batch"}
	}
	sink.labels = append(sink.labels, frame)
	sink.gaps = append(sink.gaps, frame.Gaps...)
	sink.cursor = &frame.Seq
	return nil
}

func (sink *testSink) ApplyService(_ context.Context, frame Service) error {
	sink.services = append(sink.services, frame)
	sink.gaps = append(sink.gaps, frame.Gaps...)
	sink.cursor = &frame.Seq
	return nil
}

func (sink *testSink) Quarantine(_ context.Context, quarantined Quarantined) error {
	sink.quarantined = append(sink.quarantined, quarantined)
	sink.gaps = append(sink.gaps, quarantined.Gaps...)
	sink.cursor = &quarantined.Seq
	return nil
}

func (sink *testSink) ReplaceRegistry(_ context.Context, snapshot RegistrySnapshot) error {
	sink.registry = snapshot
	return nil
}

func TestRunBootstrapsThenResumesWithRetentionGap(t *testing.T) {
	const streamPath = "/xrpc/community.labeler.sync.subscribeLabelers"
	const registryPath = "/xrpc/community.labeler.sync.getLabelers"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	labelerDID := "did:plc:ar7c4by46qjdydhdevvrndac"
	sink := &testSink{}
	var observations sync.Mutex
	var cursors []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/_health":
			_, _ = writer.Write([]byte(`{"head_seq":160,"retention_floor":150}`))
		case registryPath:
			switch cursor := request.URL.Query().Get("cursor"); cursor {
			case "":
				_, _ = writer.Write([]byte(`{"labelers":[{"did":"did:plc:first","enabled":true,"last_upstream_seq":7}],"cursor":22}`))
			case "22":
				_, _ = writer.Write([]byte(`{"labelers":[{"did":"did:plc:second","enabled":false,"last_upstream_seq":null}]}`))
			default:
				t.Errorf("unexpected registry cursor %q", cursor)
				http.Error(writer, "unexpected registry cursor", http.StatusBadRequest)
			}
		case streamPath:
			observations.Lock()
			cursors = append(cursors, request.URL.Query().Get("cursor"))
			attempt := len(cursors)
			observations.Unlock()
			connection, err := websocket.Accept(writer, request, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer connection.CloseNow()
			switch attempt {
			case 1:
				writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
					"seq": 156, "src": labelerDID, "upstreamSeq": 8120,
					"labels": []map[string]any{{
						"src": labelerDID, "uri": "did:plc:subject", "val": "spam",
						"cts": "2026-11-28T03:00:00.000Z", "sig": []byte{1, 2, 3},
						"neg": true, "ver": 1,
					}},
				})
			case 2:
				writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#info"}, map[string]any{"name": "OutdatedCursor"})
				writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#service"}, map[string]any{
					"seq": 175, "src": labelerDID, "op": "delete",
				})
				writeTestFrame(t, ctx, connection, map[string]any{"op": -1}, map[string]any{"error": "FutureCursor"})
			default:
				t.Errorf("unexpected subscription #%d", attempt)
			}
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	client, err := New(Config{URL: server.URL, BootstrapEvents: 5}, sink)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Run(ctx)
	var streamErr *streamError
	if !errors.As(err, &streamErr) || streamErr.Code != "FutureCursor" {
		t.Fatalf("Run error = %v, want FutureCursor", err)
	}
	observations.Lock()
	if want := []string{"155", "156"}; !reflect.DeepEqual(cursors, want) {
		t.Errorf("subscription cursors = %v, want %v", cursors, want)
	}
	observations.Unlock()
	// The bootstrap cursor sits ahead of the retention floor: the two gap
	// kinds distinguish permanently dropped history from retained history
	// the bounded bootstrap skipped on purpose.
	wantGaps := []Gap{
		{After: 0, Before: 150, Reason: "PreRetentionHistory"},
		{After: 149, Before: 156, Reason: "RetainedButSkipped"},
		{After: 156, Before: 175, Reason: "OutdatedCursor"},
	}
	if !reflect.DeepEqual(sink.gaps, wantGaps) {
		t.Errorf("coverage gaps = %+v, want %+v", sink.gaps, wantGaps)
	}
	if len(sink.labels) != 1 || sink.labels[0].UpstreamSeq != 8120 || len(sink.labels[0].Labels) != 1 {
		t.Fatalf("unexpected label batches: %+v", sink.labels)
	}
	label := sink.labels[0].Labels[0]
	if label.Neg == nil || !*label.Neg || !reflect.DeepEqual([]byte(label.Sig), []byte{1, 2, 3}) {
		t.Errorf("negation or signature lost: %+v", label)
	}
	if len(sink.services) != 1 || sink.services[0].Seq != 175 || sink.services[0].Collection != "app.bsky.labeler.service" {
		t.Errorf("unexpected service events: %+v", sink.services)
	}
	if len(sink.registry.Entries) != 2 || sink.registry.Entries[0].LastUpstreamSeq == nil ||
		*sink.registry.Entries[0].LastUpstreamSeq != 7 ||
		sink.registry.Entries[1].Labeler.DID != "did:plc:second" || sink.registry.Entries[1].LastUpstreamSeq != nil {
		t.Errorf("unexpected registry: %+v", sink.registry.Entries)
	}
}

// TestStreamQuarantinesRejectedFrames proves the poison-pill path: a batch
// the sink deterministically rejects is quarantined with its raw bytes and
// the stream continues past it, unknown message types are ignored safely,
// and later frames still apply.
func TestStreamQuarantinesRejectedFrames(t *testing.T) {
	const streamPath = "/xrpc/community.labeler.sync.subscribeLabelers"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	labelerDID := "did:plc:ar7c4by46qjdydhdevvrndac"
	sink := &testSink{rejectSeq: 983}

	rejectedBody, err := cbor.Marshal(map[string]any{
		"seq": 983, "src": labelerDID, "upstreamSeq": 8123,
		"labels": []map[string]any{{
			"src": "did:plc:someone-else", "uri": "did:plc:subject", "val": "forged",
			"cts": "2026-11-28T03:00:00Z",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	var observations sync.Mutex
	var cursors []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/_health":
			_, _ = writer.Write([]byte(`{"head_seq":1000,"retention_floor":0}`))
		case "/xrpc/community.labeler.sync.getLabelers":
			_, _ = writer.Write([]byte(`{"labelers":[]}`))
		case streamPath:
			observations.Lock()
			cursors = append(cursors, request.URL.Query().Get("cursor"))
			observations.Unlock()
			connection, err := websocket.Accept(writer, request, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer connection.CloseNow()
			writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 980, "src": labelerDID, "upstreamSeq": 8120,
				"labels": []map[string]any{{
					"src": labelerDID, "uri": "did:plc:subject", "val": "spam",
					"cts": "2026-11-28T03:00:00Z",
				}},
			})
			writeTestRawFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#labels"}, rejectedBody)
			writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#mystery"}, map[string]any{"seq": 984})
			writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
				"seq": 985, "src": labelerDID, "upstreamSeq": 8125,
				"labels": []map[string]any{{
					"src": labelerDID, "uri": "did:plc:subject", "val": "scam",
					"cts": "2026-11-28T03:01:00Z",
				}},
			})
			writeTestFrame(t, ctx, connection, map[string]any{"op": -1}, map[string]any{"error": "FutureCursor"})
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	client, err := New(Config{URL: server.URL, BootstrapEvents: 0}, sink)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Run(ctx)
	var streamErr *streamError
	if !errors.As(err, &streamErr) || streamErr.Code != "FutureCursor" {
		t.Fatalf("Run error = %v, want FutureCursor", err)
	}

	if len(sink.quarantined) != 1 {
		t.Fatalf("quarantined = %+v", sink.quarantined)
	}
	quarantined := sink.quarantined[0]
	if quarantined.Seq != 983 || quarantined.Reason == "" ||
		!bytes.Contains(quarantined.Raw, []byte("forged")) {
		t.Fatalf("quarantine record = %+v", quarantined)
	}
	// The quarantined raw bytes are the exact frame body and decode back.
	var wire struct {
		Seq    int64  `cbor:"seq"`
		Labels []any  `cbor:"labels"`
		Src    string `cbor:"src"`
	}
	if err := cbor.Unmarshal(quarantined.Raw, &wire); err != nil || wire.Seq != 983 {
		t.Fatalf("quarantine raw does not decode: %v, %+v", err, wire)
	}
	// The stream continued past the poison pill and the unknown type.
	values := make([]int64, 0, len(sink.labels))
	for _, batch := range sink.labels {
		values = append(values, batch.Seq)
	}
	if !reflect.DeepEqual(values, []int64{980, 985}) {
		t.Fatalf("applied batches = %v", values)
	}
	if sink.cursor == nil || *sink.cursor != 985 {
		t.Fatalf("cursor after quarantine = %v", sink.cursor)
	}
	if len(sink.registry.Entries) != 0 || len(sink.registry.Invalid) != 0 {
		t.Fatalf("registry = %+v", sink.registry)
	}
}

func writeTestFrame(t *testing.T, ctx context.Context, connection *websocket.Conn, header, body any) {
	t.Helper()
	encodedBody, err := cbor.Marshal(body)
	if err != nil {
		t.Error(err)
		return
	}
	writeTestRawFrame(t, ctx, connection, header, encodedBody)
}

func writeTestRawFrame(t *testing.T, ctx context.Context, connection *websocket.Conn, header any, body []byte) {
	t.Helper()
	encodedHeader, err := cbor.Marshal(header)
	if err != nil {
		t.Error(err)
		return
	}
	if err := connection.Write(ctx, websocket.MessageBinary, append(encodedHeader, body...)); err != nil {
		t.Error(err)
	}
}

func TestMissingRegistryArrayPreservesSnapshot(t *testing.T) {
	for _, body := range []string{"{}", `{"labelers":null}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
		sink := &testSink{registry: RegistrySnapshot{Entries: []RegistryEntry{{Labeler: Labeler{DID: "did:web:example.com"}}}}}
		client, err := New(Config{URL: server.URL}, sink)
		if err != nil {
			t.Fatal(err)
		}
		err = client.loadRegistry(t.Context())
		server.Close()
		if err == nil || len(sink.registry.Entries) != 1 {
			t.Fatalf("response %s replaced snapshot: %v %v", body, err, sink.registry.Entries)
		}
	}
}

// TestLoadRegistryIsolatesInvalidEntries checks that malformed entries are
// isolated with their raw bytes while valid entries still reach the sink.
func TestLoadRegistryIsolatesInvalidEntries(t *testing.T) {
	pages := map[string]string{
		"": `{"labelers":[` +
			`{"did":"did:plc:good","enabled":true,"last_upstream_seq":7},` +
			`{"did":"did:plc:typed","enabled":"yes"},` +
			`{"did":123},` +
			`{"did":"did:plc:ok2","enabled":false}` +
			`],"cursor":5}`,
		"5": `{"labelers":[]}`,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page, ok := pages[r.URL.Query().Get("cursor")]
		if !ok {
			http.Error(w, "unexpected cursor", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(page))
	}))
	sink := &testSink{}
	client, err := New(Config{URL: server.URL}, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.loadRegistry(t.Context()); err != nil {
		t.Fatalf("one malformed entry failed the whole refresh: %v", err)
	}
	server.Close()

	if len(sink.registry.Entries) != 2 ||
		sink.registry.Entries[0].Labeler.DID != "did:plc:good" ||
		sink.registry.Entries[1].Labeler.DID != "did:plc:ok2" {
		t.Fatalf("valid entries = %+v", sink.registry.Entries)
	}
	if len(sink.registry.Invalid) != 2 {
		t.Fatalf("invalid entries = %+v", sink.registry.Invalid)
	}
	if sink.registry.Invalid[0].DID != "did:plc:typed" || sink.registry.Invalid[0].Raw == nil ||
		sink.registry.Invalid[1].DID != "" {
		t.Fatalf("invalid entry details = %+v", sink.registry.Invalid)
	}
}

// TestBootstrapFloorOneDoesNotRecordEmptyPreRetentionGap checks that when a
// relay retains everything from sequence 1 (retention_floor=1), bootstrapping
// ahead of sequence 1 records only RetainedButSkipped and not an empty (0, 1)
// PreRetentionHistory gap.
func TestBootstrapFloorOneDoesNotRecordEmptyPreRetentionGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sink := &testSink{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/_health":
			_, _ = writer.Write([]byte(`{"head_seq":100,"retention_floor":1}`))
		case "/xrpc/community.labeler.sync.getLabelers":
			_, _ = writer.Write([]byte(`{"labelers":[]}`))
		case "/xrpc/community.labeler.sync.subscribeLabelers":
			connection, err := websocket.Accept(writer, request, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer connection.CloseNow()
			writeTestFrame(t, ctx, connection, map[string]any{"op": 1, "t": "#service"}, map[string]any{
				"seq": 91, "src": "did:plc:labeler", "op": "delete",
			})
			writeTestFrame(t, ctx, connection, map[string]any{"op": -1}, map[string]any{"error": "FutureCursor"})
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	client, err := New(Config{URL: server.URL, BootstrapEvents: 10}, sink)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Run(ctx)
	var streamErr *streamError
	if !errors.As(err, &streamErr) || streamErr.Code != "FutureCursor" {
		t.Fatalf("Run error = %v, want FutureCursor", err)
	}
	wantGaps := []Gap{{After: 0, Before: 91, Reason: "RetainedButSkipped"}}
	if !reflect.DeepEqual(sink.gaps, wantGaps) {
		t.Fatalf("gaps = %+v, want %+v", sink.gaps, wantGaps)
	}
}

type batchTestSink struct {
	testSink
	batchCalls int
	rejectSeq  int64
}

func (s *batchTestSink) ApplyLabels(ctx context.Context, batch Labels) error {
	if batch.Seq == s.rejectSeq {
		return &RejectedFrame{Reason: "SyntheticReject"}
	}
	return s.testSink.ApplyLabels(ctx, batch)
}

func (s *batchTestSink) ApplyLabelsBatch(ctx context.Context, batches []Labels) error {
	s.batchCalls++
	for _, b := range batches {
		if b.Seq == s.rejectSeq {
			return &RejectedFrame{Reason: "SyntheticReject"}
		}
	}
	for _, b := range batches {
		if err := s.testSink.ApplyLabels(ctx, b); err != nil {
			return err
		}
	}
	return nil
}

func TestStreamBatchingAndQuarantineFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := int64(9)
	sink := &batchTestSink{rejectSeq: 12}
	sink.cursor = &start

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/xrpc/community.labeler.sync.getLabelers":
			_, _ = writer.Write([]byte(`{"labelers":[]}`))
		case "/xrpc/community.labeler.sync.subscribeLabelers":
			conn, err := websocket.Accept(writer, request, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.CloseNow()
			for seq := int64(10); seq <= 14; seq++ {
				writeTestFrame(t, ctx, conn, map[string]any{"op": 1, "t": "#labels"}, map[string]any{
					"seq": seq, "upstreamSeq": seq, "src": "did:plc:lbl",
					"labels": []map[string]any{{
						"src": "did:plc:lbl", "uri": "did:plc:subj", "val": "ok",
						"cts": "2026-05-01T00:00:00Z",
					}},
				})
			}
			writeTestFrame(t, ctx, conn, map[string]any{"op": -1}, map[string]any{"error": "FutureCursor"})
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	client, err := New(Config{URL: server.URL}, sink)
	if err != nil {
		t.Fatal(err)
	}
	err = client.Run(ctx)
	var streamErr *streamError
	if !errors.As(err, &streamErr) || streamErr.Code != "FutureCursor" {
		t.Fatalf("Run error = %v, want FutureCursor", err)
	}
	if len(sink.quarantined) != 1 || sink.quarantined[0].Seq != 12 {
		t.Fatalf("quarantined = %+v, want seq 12", sink.quarantined)
	}
	if len(sink.labels) != 4 {
		t.Fatalf("applied labels = %d, want 4 (seqs 10, 11, 13, 14)", len(sink.labels))
	}
}
