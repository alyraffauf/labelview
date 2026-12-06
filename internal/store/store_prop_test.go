package store

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

type modelCanonicalKey struct {
	labelerDID string
	subjectURI string
	subjectCID string
	value      string
	negated    bool
	createdAt  string
	expiresAt  string
}

type modelEvent struct {
	id         int64
	sequence   int64
	labelerDID string
	subjectURI string
	subjectCID string
	value      string
	negated    bool
	createdAt  time.Time
	createdUS  int64
	expiresAt  *time.Time
	signature  []byte
	rawCBOR    []byte
	via        int
}

type modelRecord struct {
	uri           string
	repo          string
	collection    string
	rkey          string
	cid           string
	createdUS     *int64
	latestLabelUS int64
	sortUS        int64
	deleted       bool
	nextLookup    int64
}

type modelOrigin struct {
	did              string
	endpoint         string
	endpointSource   string
	discoverySource  string
	status           string
	cursor           int64
	earliestSeq      *int64
	latestSeq        *int64
	labelsApplied    int64
	labelsDuplicated int64
	rejectedMessages int64
	attempts         int64
	lastError        string
}

type storeStateMachine struct {
	t               *testing.T
	dbPath          string
	storeRawCBOR    bool
	storeSignatures bool
	db              *Store

	// Independent reference model using plain Go maps and slices.
	relayCursor int64
	relayID     string
	nextEventID int64
	canonical   map[modelCanonicalKey]bool
	events      []modelEvent
	labelers    map[string]Labeler
	delisted    map[string]bool
	origins     map[string]*modelOrigin
	records     map[string]*modelRecord
	gaps        map[[2]int64]map[string]bool
	gapCount    int64
	quarantined map[int64]QuarantinedFrame
	services    map[int64]ServiceEvent
}

var (
	propLabelers = []string{"did:plc:lbl1", "did:plc:lbl2", "did:plc:lbl3", "did:web:lbl4.example"}
	propAuthors  = []string{"did:plc:alice", "did:plc:bob"}
	propValues   = []string{"spam", "nsfw", "rude", "!hide"}
)

func genPropSubject(t *rapid.T, label string) string {
	author := rapid.SampledFrom(propAuthors).Draw(t, label+".author")
	switch rapid.IntRange(0, 4).Draw(t, label+".kind") {
	case 0:
		return author
	case 1:
		return "at://" + author + "/app.bsky.actor.profile/self"
	case 2:
		rkey := rapid.SampledFrom([]string{"p1", "p2", "p3"}).Draw(t, label+".rkey")
		return "at://" + author + "/app.bsky.feed.post/" + rkey
	case 3:
		rkey := rapid.SampledFrom([]string{"l1", "l2"}).Draw(t, label+".listRkey")
		return "at://" + author + "/app.bsky.graph.list/" + rkey
	default:
		return "at://" + author + "/sh.tangled.repo/main"
	}
}

func genPropEvent(t *rapid.T, label string, fixedLabeler string) Event {
	lbl := fixedLabeler
	if lbl == "" {
		lbl = rapid.SampledFrom(propLabelers).Draw(t, label+".labeler")
	}
	sec := rapid.Int64Range(1700000000, 1700000010).Draw(t, label+".sec")
	usec := rapid.SampledFrom([]int64{0, 123456, 500000}).Draw(t, label+".usec")
	createdAt := time.Unix(sec, usec*1000).UTC()
	var expiresAt *time.Time
	if rapid.Bool().Draw(t, label+".hasExp") {
		exp := createdAt.Add(24 * time.Hour)
		expiresAt = &exp
	}
	cid := rapid.SampledFrom([]string{"", "bafy1", "bafy2"}).Draw(t, label+".cid")
	return Event{
		UpstreamSequence: rapid.Int64Range(1, 500).Draw(t, label+".upSeq"),
		LabelerDID:       lbl,
		SubjectURI:       genPropSubject(t, label+".subj"),
		SubjectCID:       cid,
		Value:            rapid.SampledFrom(propValues).Draw(t, label+".val"),
		Negated:          rapid.Bool().Draw(t, label+".neg"),
		CreatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		Signature:        []byte{1, 2, 3},
		RawCBOR:          []byte{0xa1, 0x61, 'a', 0x01},
	}
}

func (m *storeStateMachine) canonicalKey(e Event) modelCanonicalKey {
	var exp string
	if e.ExpiresAt != nil {
		exp = encodeTime(*e.ExpiresAt)
	}
	return modelCanonicalKey{
		labelerDID: e.LabelerDID,
		subjectURI: e.SubjectURI,
		subjectCID: e.SubjectCID,
		value:      e.Value,
		negated:    e.Negated,
		createdAt:  encodeTime(e.CreatedAt),
		expiresAt:  exp,
	}
}

func (m *storeStateMachine) maybeQueueRecord(subjectURI string, createdUS int64) {
	repo, col, rkey, ok := ParseRecordURI(subjectURI)
	if !ok {
		return
	}
	rec, exists := m.records[subjectURI]
	if !exists {
		m.records[subjectURI] = &modelRecord{
			uri: subjectURI, repo: repo, collection: col, rkey: rkey,
			latestLabelUS: createdUS, sortUS: createdUS,
		}
		return
	}
	if createdUS > rec.latestLabelUS {
		rec.latestLabelUS = createdUS
	}
	if rec.createdUS == nil && createdUS > rec.sortUS {
		rec.sortUS = createdUS
	}
}

func (m *storeStateMachine) recordModelGap(g Gap) {
	k := [2]int64{g.FromSequence, g.ToSequence}
	if m.gaps[k] == nil {
		m.gaps[k] = map[string]bool{}
	}
	if !m.gaps[k][g.Reason] {
		m.gaps[k][g.Reason] = true
		m.gapCount++
	}
}

func (m *storeStateMachine) ApplyRelayFrame(t *rapid.T) {
	ctx := context.Background()
	seq := m.relayCursor + rapid.Int64Range(-1, 3).Draw(t, "seqDelta")
	if seq <= 0 {
		seq = 1
	}
	n := rapid.IntRange(0, 4).Draw(t, "nEvents")
	events := make([]Event, n)
	for i := range n {
		events[i] = genPropEvent(t, fmt.Sprintf("e%d", i), "")
		events[i].BatchPosition = i
	}
	// Optionally inject an invalid event to verify full-frame rollback atomicity.
	injectInvalid := n > 0 && rapid.IntRange(0, 7).Draw(t, "invalidFrame") == 0
	if injectInvalid {
		if rapid.Bool().Draw(t, "emptySubject") {
			events[n-1].SubjectURI = ""
		} else {
			events[n-1].LabelerDID = ""
		}
	}

	var svc *Service
	if rapid.Bool().Draw(t, "hasSvc") {
		op := rapid.SampledFrom([]string{"create", "update", "delete"}).Draw(t, "svcOp")
		svc = &Service{
			LabelerDID:     rapid.SampledFrom(propLabelers).Draw(t, "svcDID"),
			Operation:      op,
			Collection:     "app.bsky.labeler.service",
			Record:         []byte{0xa0},
			DiscoverOrigin: rapid.Bool().Draw(t, "discoverOrigin"),
		}
		if op == "delete" {
			svc.Record = nil
		}
	}

	var gaps []Gap
	if rapid.Bool().Draw(t, "hasGap") {
		gaps = []Gap{{
			FromSequence: rapid.Int64Range(0, 5).Draw(t, "gapFrom"),
			ToSequence:   rapid.Int64Range(6, 10).Draw(t, "gapTo"),
			Reason:       rapid.SampledFrom([]string{"PreRetentionHistory", "OutdatedCursor"}).Draw(t, "gapReason"),
			DetectedAt:   time.Unix(1700000100, 0).UTC(),
		}}
	}

	frame := Frame{
		Sequence:   seq,
		ReceivedAt: time.Unix(1700000000+seq, 0).UTC(),
		Events:     events,
		Service:    svc,
		Gaps:       gaps,
	}
	err := m.db.ApplyFrame(ctx, frame)
	if seq <= m.relayCursor {
		if err != nil {
			t.Fatalf("replayed frame %d (cursor %d) errored: %v", seq, m.relayCursor, err)
		}
		return
	}
	if injectInvalid {
		if err == nil {
			t.Fatalf("expected invalid frame %+v to fail and roll back", frame)
		}
		return
	}
	if err != nil {
		t.Fatalf("ApplyFrame(%d): %v", seq, err)
	}

	m.relayCursor = seq
	for _, ev := range events {
		ck := m.canonicalKey(ev)
		if m.canonical[ck] {
			continue
		}
		m.canonical[ck] = true
		m.nextEventID++
		var sig, raw []byte
		if m.storeSignatures {
			sig = ev.Signature
		}
		if m.storeRawCBOR {
			raw = ev.RawCBOR
		}
		evUS := timeToMicros(ev.CreatedAt)
		m.events = append(m.events, modelEvent{
			id: m.nextEventID, sequence: seq, labelerDID: ev.LabelerDID,
			subjectURI: ev.SubjectURI, subjectCID: ev.SubjectCID, value: ev.Value,
			negated: ev.Negated, createdAt: ev.CreatedAt, createdUS: evUS,
			expiresAt: ev.ExpiresAt, signature: sig, rawCBOR: raw, via: ViaRelay,
		})
		m.maybeQueueRecord(ev.SubjectURI, evUS)
	}
	if svc != nil {
		m.services[seq] = ServiceEvent{
			Sequence: seq, LabelerDID: svc.LabelerDID, Operation: svc.Operation,
			Collection: svc.Collection, Record: svc.Record, ReceivedAt: frame.ReceivedAt,
		}
		if svc.Operation == "create" || svc.Operation == "update" {
			if _, exists := m.labelers[svc.LabelerDID]; !exists && !m.delisted[svc.LabelerDID] {
				m.labelers[svc.LabelerDID] = Labeler{
					DID: svc.LabelerDID, Source: "stream", Enabled: true,
					Declarations: []string{svc.Collection},
				}
			}
			if svc.DiscoverOrigin {
				if _, exists := m.origins[svc.LabelerDID]; !exists {
					m.origins[svc.LabelerDID] = &modelOrigin{
						did: svc.LabelerDID, discoverySource: "declaration", status: OriginPending,
					}
				}
			}
		}
	}
	for _, g := range gaps {
		m.recordModelGap(g)
	}
}

func (m *storeStateMachine) QuarantineRelayFrame(t *rapid.T) {
	ctx := context.Background()
	seq := m.relayCursor + rapid.Int64Range(0, 2).Draw(t, "qDelta")
	if seq <= 0 {
		seq = 1
	}
	q := Quarantine{
		Sequence:   seq,
		Reason:     "MalformedTest",
		Raw:        []byte{0xde, 0xad},
		ReceivedAt: time.Unix(1700000000+seq, 0).UTC(),
	}
	if err := m.db.QuarantineFrame(ctx, q); err != nil {
		t.Fatalf("QuarantineFrame(%d): %v", seq, err)
	}
	if seq <= m.relayCursor {
		return
	}
	m.relayCursor = seq
	m.quarantined[seq] = QuarantinedFrame{
		Sequence: seq, Reason: q.Reason, Raw: q.Raw, ReceivedAt: q.ReceivedAt,
	}
}

func (m *storeStateMachine) UpsertOrigin(t *rapid.T) {
	ctx := context.Background()
	did := rapid.SampledFrom(propLabelers).Draw(t, "did")
	ep := rapid.SampledFrom([]string{"", "https://a.example", "https://b.example"}).Draw(t, "ep")
	if err := m.db.UpsertOrigins(ctx, []Origin{{DID: did, Endpoint: ep}}); err != nil {
		t.Fatalf("UpsertOrigins: %v", err)
	}
	epSrc := ""
	if ep != "" {
		epSrc = "registry"
	}
	orig, exists := m.origins[did]
	if !exists {
		m.origins[did] = &modelOrigin{
			did: did, endpoint: ep, endpointSource: epSrc,
			discoverySource: "registry", status: OriginPending,
		}
	} else if orig.endpointSource == "" || orig.endpointSource == "registry" {
		orig.endpoint = ep
		orig.endpointSource = epSrc
	}
}

func (m *storeStateMachine) ApplyOriginBatch(t *rapid.T) {
	if len(m.origins) == 0 {
		return
	}
	ctx := context.Background()
	dids := make([]string, 0, len(m.origins))
	for d := range m.origins {
		dids = append(dids, d)
	}
	slices.Sort(dids)
	did := rapid.SampledFrom(dids).Draw(t, "originDID")
	orig := m.origins[did]

	batchLen := rapid.IntRange(1, 4).Draw(t, "batchLen")
	frames := make([]OriginFrame, batchLen)
	nextSeq := orig.cursor
	for i := range batchLen {
		// Mix advancing sequences and occasional replays (seq <= cursor).
		delta := rapid.Int64Range(-1, 3).Draw(t, fmt.Sprintf("f%d.delta", i))
		seq := nextSeq + delta
		if seq <= 0 {
			seq = 1
		}
		if seq > nextSeq {
			nextSeq = seq
		}
		rejected := ""
		var evs []Event
		if rapid.IntRange(0, 4).Draw(t, fmt.Sprintf("f%d.rej", i)) == 0 {
			rejected = "BadOriginMsg"
			// Deliberately sometimes attach events alongside RejectedReason to
			// test the contract that rejected frames apply no events!
			if rapid.Bool().Draw(t, fmt.Sprintf("f%d.rejWithEvents", i)) {
				evs = []Event{genPropEvent(t, fmt.Sprintf("f%d.rejev", i), did)}
			}
		} else {
			ne := rapid.IntRange(1, 3).Draw(t, fmt.Sprintf("f%d.ne", i))
			evs = make([]Event, ne)
			for j := range ne {
				evs[j] = genPropEvent(t, fmt.Sprintf("f%d.e%d", i, j), did)
			}
		}
		frames[i] = OriginFrame{
			DID:            did,
			Seq:            seq,
			Events:         evs,
			ReceivedAt:     time.Unix(1700001000+seq, 0).UTC(),
			RejectedReason: rejected,
		}
	}

	var gotApplied, gotDup int64
	var err error
	if batchLen == 1 {
		gotApplied, gotDup, err = m.db.ApplyOriginFrame(ctx, frames[0])
	} else {
		gotApplied, gotDup, err = m.db.ApplyOriginFrames(ctx, frames)
	}
	if err != nil {
		t.Fatalf("ApplyOriginFrames(%s): %v", did, err)
	}

	var wantApplied, wantDup int64
	for _, f := range frames {
		if f.Seq <= orig.cursor {
			continue
		}
		if orig.earliestSeq == nil {
			s := f.Seq
			orig.earliestSeq = &s
		}
		orig.cursor = f.Seq
		s := f.Seq
		orig.latestSeq = &s
		orig.lastError = f.RejectedReason
		if f.RejectedReason != "" {
			orig.rejectedMessages++
			continue
		}
		for _, ev := range f.Events {
			ck := m.canonicalKey(ev)
			if m.canonical[ck] {
				wantDup++
				continue
			}
			m.canonical[ck] = true
			m.nextEventID++
			wantApplied++
			var sig, raw []byte
			if m.storeSignatures {
				sig = ev.Signature
			}
			if m.storeRawCBOR {
				raw = ev.RawCBOR
			}
			evUS := timeToMicros(ev.CreatedAt)
			m.events = append(m.events, modelEvent{
				id: m.nextEventID, sequence: 0, labelerDID: ev.LabelerDID,
				subjectURI: ev.SubjectURI, subjectCID: ev.SubjectCID, value: ev.Value,
				negated: ev.Negated, createdAt: ev.CreatedAt, createdUS: evUS,
				expiresAt: ev.ExpiresAt, signature: sig, rawCBOR: raw, via: ViaOrigin,
			})
			m.maybeQueueRecord(ev.SubjectURI, evUS)
		}
	}
	orig.labelsApplied += wantApplied
	orig.labelsDuplicated += wantDup
	if gotApplied != wantApplied || gotDup != wantDup {
		t.Fatalf("ApplyOriginFrames(%s) applied/dup = (%d,%d), want (%d,%d)", did, gotApplied, gotDup, wantApplied, wantDup)
	}
}

func (m *storeStateMachine) MarkOriginOutcome(t *rapid.T) {
	if len(m.origins) == 0 {
		return
	}
	ctx := context.Background()
	dids := make([]string, 0, len(m.origins))
	for d := range m.origins {
		dids = append(dids, d)
	}
	slices.Sort(dids)
	did := rapid.SampledFrom(dids).Draw(t, "did")
	status := rapid.SampledFrom([]string{OriginActive, OriginQuiet, OriginBackoff, OriginDeferred}).Draw(t, "status")
	attempts := rapid.Int64Range(0, 5).Draw(t, "attempts")
	resEP := ""
	resSrc := ""
	if rapid.Bool().Draw(t, "resolved") {
		resEP = "https://verified.example"
		resSrc = "didDocument"
	}
	outcome := OriginOutcome{
		Status: status, Attempts: attempts, LastError: "err",
		ResolvedEndpoint: resEP, ResolvedSource: resSrc,
	}
	if err := m.db.MarkOriginResult(ctx, did, outcome); err != nil {
		t.Fatalf("MarkOriginResult: %v", err)
	}
	orig := m.origins[did]
	orig.status = status
	orig.attempts = attempts
	orig.lastError = "err"
	if resEP != "" {
		orig.endpoint = resEP
		orig.endpointSource = resSrc
	}
}

func (m *storeStateMachine) ReplaceRegistrySnapshot(t *rapid.T) {
	ctx := context.Background()
	n := rapid.IntRange(0, len(propLabelers)).Draw(t, "nLabelers")
	seen := map[string]bool{}
	var snap []Labeler
	for i := range n {
		did := rapid.SampledFrom(propLabelers).Draw(t, fmt.Sprintf("r%d", i))
		if seen[did] {
			continue
		}
		seen[did] = true
		snap = append(snap, Labeler{
			DID:          did,
			Endpoint:     "https://" + did + ".example",
			Source:       "directory",
			Enabled:      rapid.Bool().Draw(t, fmt.Sprintf("en%d", i)),
			UpdatedAt:    time.Unix(1700002000, 0).UTC(),
			Declarations: []string{"app.bsky.labeler.service"},
		})
	}
	var invalid []InvalidRegistryEntry
	if rapid.Bool().Draw(t, "hasInvalid") {
		invDID := rapid.SampledFrom(propLabelers).Draw(t, "invDID")
		if !seen[invDID] {
			invalid = append(invalid, InvalidRegistryEntry{
				DID: invDID, Reason: "bad json", Raw: []byte(`{"did":"` + invDID + `"}`),
			})
		}
	}
	if err := m.db.ReplaceRegistry(ctx, snap, invalid); err != nil {
		t.Fatalf("ReplaceRegistry: %v", err)
	}

	retained := map[string]bool{}
	for _, inv := range invalid {
		retained[inv.DID] = true
	}
	for did := range m.labelers {
		if !seen[did] && !retained[did] {
			delete(m.labelers, did)
			m.delisted[did] = true
		}
	}
	for _, lbl := range snap {
		delete(m.delisted, lbl.DID)
		m.labelers[lbl.DID] = lbl
	}
}

func (m *storeStateMachine) ResolveDueRecords(t *rapid.T) {
	if len(m.records) == 0 {
		return
	}
	ctx := context.Background()
	uris, err := m.db.DueRecords(ctx, time.Now().Add(time.Minute), 10)
	if err != nil {
		t.Fatalf("DueRecords: %v", err)
	}
	if len(uris) == 0 {
		return
	}
	results := make([]RecordLookupResult, len(uris))
	future := time.Now().Add(24 * time.Hour)
	for i, uri := range uris {
		rec := m.records[uri]
		switch rapid.IntRange(0, 3).Draw(t, fmt.Sprintf("r%d.outcome", i)) {
		case 0: // Live record with createdAt
			cid := rapid.SampledFrom([]string{"bafy1", "bafy2"}).Draw(t, fmt.Sprintf("r%d.cid", i))
			ts := rapid.SampledFrom([]string{
				"2026-01-01T00:00:00Z",
				"2026-01-01T00:00:00.250Z",
				"2026-01-02T12:00:00.000Z",
			}).Draw(t, fmt.Sprintf("r%d.ts", i))
			results[i] = RecordLookupResult{
				URI: uri, Status: RecordLookupLive, CID: cid, CreatedAt: ts, SortKey: ts, Next: future,
			}
			us, _ := parseMicros(ts)
			rec.cid = cid
			rec.createdUS = &us
			rec.sortUS = us
			rec.deleted = false
			rec.nextLookup = future.Unix()
		case 1: // Live record without createdAt (lexicon without timestamp field)
			cid := rapid.SampledFrom([]string{"bafy1", "bafy2"}).Draw(t, fmt.Sprintf("r%d.cidNoTs", i))
			results[i] = RecordLookupResult{
				URI: uri, Status: RecordLookupLive, CID: cid, Next: future,
			}
			rec.cid = cid
			rec.createdUS = nil
			rec.sortUS = rec.latestLabelUS
			rec.deleted = false
			rec.nextLookup = future.Unix()
		case 2: // Confirmed deleted record
			results[i] = RecordLookupResult{URI: uri, Status: RecordLookupDeleted, Next: future}
			rec.cid = ""
			rec.deleted = true
			rec.nextLookup = future.Unix()
		case 3: // Transient failure (preserves existing metadata)
			results[i] = RecordLookupResult{URI: uri, Status: RecordLookupTransient, Next: future}
			rec.nextLookup = future.Unix()
		}
	}
	if err := m.db.SaveRecordLookups(ctx, results); err != nil {
		t.Fatalf("SaveRecordLookups: %v", err)
	}
}

func (m *storeStateMachine) ReopenDatabase(t *rapid.T) {
	ctx := context.Background()
	if err := m.db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db, err := OpenWithOptions(ctx, m.dbPath, Options{
		StoreRawCBOR:    m.storeRawCBOR,
		StoreSignatures: m.storeSignatures,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	m.db = db
}

func (m *storeStateMachine) Check(t *rapid.T) {
	ctx := context.Background()

	// 1. Relay state, gaps, quarantine, and service events invariants.
	st, err := m.db.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if st.Cursor != m.relayCursor || st.GapCount != m.gapCount || st.QuarantineCount != int64(len(m.quarantined)) {
		t.Fatalf("State = %+v, want cursor=%d gaps=%d quar=%d", st, m.relayCursor, m.gapCount, len(m.quarantined))
	}
	if gaps, err := m.db.ListGaps(ctx); err != nil || int64(len(gaps)) != m.gapCount {
		t.Fatalf("ListGaps = %d (%v), want %d", len(gaps), err, m.gapCount)
	}
	if qf, err := m.db.ListQuarantinedFrames(ctx); err != nil || len(qf) != len(m.quarantined) {
		t.Fatalf("ListQuarantinedFrames = %d (%v), want %d", len(qf), err, len(m.quarantined))
	}
	if svcs, err := m.db.ListServiceEvents(ctx); err != nil || len(svcs) != len(m.services) {
		t.Fatalf("ListServiceEvents = %d (%v), want %d", len(svcs), err, len(m.services))
	}

	// 2. Paginate events per labeler and compare exact descending (createdKey, id) order.
	pageLimit := rapid.IntRange(1, 5).Draw(t, "check.limit")
	for _, did := range propLabelers {
		var want []modelEvent
		for _, e := range m.events {
			if e.labelerDID == did {
				want = append(want, e)
			}
		}
		sortModelEventsDesc(want)
		got := collectAllEvents(t, m.db, EventQuery{LabelerDID: did, Limit: pageLimit})
		assertEventsMatch(t, "labeler "+did, got, want)
	}

	// 3. Paginate events by account DID (must include DID + profile/self union).
	for _, author := range propAuthors {
		profile := "at://" + author + "/app.bsky.actor.profile/self"
		var want []modelEvent
		for _, e := range m.events {
			if e.subjectURI == author || e.subjectURI == profile {
				want = append(want, e)
			}
		}
		sortModelEventsDesc(want)
		got := collectAllEvents(t, m.db, EventQuery{Subject: author, Limit: pageLimit})
		assertEventsMatch(t, "subject "+author, got, want)
	}

	// 4. Paginate labeled records per repo (both default and includeDeleted)
	// and verify CID filtering, ordering, and ListRepoCollections counts.
	includeDel := rapid.Bool().Draw(t, "check.includeDeleted")
	for _, repo := range propAuthors {
		var want []*modelRecord
		wantCols := map[string]int64{}
		for _, r := range m.records {
			if r.repo != repo {
				continue
			}
			if r.deleted && !includeDel {
				continue
			}
			// When live and CID is known, require at least one matching label.
			if !r.deleted && r.cid != "" {
				matched := false
				for _, e := range m.events {
					if e.subjectURI == r.uri && (e.subjectCID == "" || e.subjectCID == r.cid) {
						matched = true
						break
					}
				}
				if !matched {
					continue
				}
			}
			want = append(want, r)
			wantCols[r.collection]++
		}
		got := collectAllRecords(t, m.db, RecordQuery{DID: repo, IncludeDeleted: includeDel, Limit: pageLimit})
		if len(got) != len(want) {
			t.Fatalf("ListLabeledRecords(%s, del=%v): got %d (%+v), want %d", repo, includeDel, len(got), got, len(want))
		}
		for i := 1; i < len(got); i++ {
			if got[i-1].SortUS < got[i].SortUS || (got[i-1].SortUS == got[i].SortUS && got[i-1].ID <= got[i].ID) {
				t.Fatalf("ListLabeledRecords(%s) out of order: %+v before %+v", repo, got[i-1], got[i])
			}
		}
		gotByURI := map[string]IndexedRecord{}
		for _, rec := range got {
			gotByURI[rec.URI] = rec
		}
		for _, wr := range want {
			gr, ok := gotByURI[wr.uri]
			if !ok {
				t.Fatalf("ListLabeledRecords(%s) missing %s", repo, wr.uri)
			}
			wantCreated := ""
			if wr.createdUS != nil {
				wantCreated = formatMicrosRFC3339(*wr.createdUS)
			}
			if gr.CID != wr.cid || gr.Collection != wr.collection || gr.Rkey != wr.rkey ||
				gr.Deleted != wr.deleted || gr.CreatedAt != wantCreated ||
				gr.LatestLabelAt != formatMicrosRFC3339(wr.latestLabelUS) {
				t.Fatalf("ListLabeledRecords(%s) record %s = %+v, want %+v", repo, wr.uri, gr, wr)
			}
		}
		gotCols, err := m.db.ListRepoCollections(ctx, repo, includeDel)
		if err != nil {
			t.Fatalf("ListRepoCollections(%s): %v", repo, err)
		}
		if len(gotCols) != len(wantCols) {
			t.Fatalf("ListRepoCollections(%s) = %+v, want %+v", repo, gotCols, wantCols)
		}
		for _, c := range gotCols {
			if wantCols[c.Collection] != c.Count {
				t.Fatalf("ListRepoCollections(%s) %s = %d, want %d", repo, c.Collection, c.Count, wantCols[c.Collection])
			}
		}
	}

	// 5. Registry + tombstones invariant.
	gotLabelers := collectAllLabelers(t, m.db, pageLimit)
	if len(gotLabelers) != len(m.labelers) {
		t.Fatalf("ListLabelers: got %d, want %d", len(gotLabelers), len(m.labelers))
	}
	delisted, err := m.db.ListDelistedLabelers(ctx)
	if err != nil {
		t.Fatalf("ListDelistedLabelers: %v", err)
	}
	if len(delisted) != len(m.delisted) {
		t.Fatalf("ListDelistedLabelers: got %d, want %d", len(delisted), len(m.delisted))
	}

	// 6. Origins state invariant.
	gotOrigins, err := m.db.ListAllOrigins(ctx)
	if err != nil {
		t.Fatalf("ListAllOrigins: %v", err)
	}
	if len(gotOrigins) != len(m.origins) {
		t.Fatalf("ListAllOrigins: got %d, want %d", len(gotOrigins), len(m.origins))
	}
	for _, goOrig := range gotOrigins {
		mo := m.origins[goOrig.DID]
		if mo == nil {
			t.Fatalf("unexpected origin %s", goOrig.DID)
		}
		if goOrig.Cursor != mo.cursor || goOrig.Status != mo.status ||
			goOrig.Endpoint != mo.endpoint || goOrig.EndpointSource != mo.endpointSource ||
			goOrig.LabelsApplied != mo.labelsApplied || goOrig.LabelsDuplicated != mo.labelsDuplicated ||
			goOrig.RejectedMessages != mo.rejectedMessages || goOrig.Attempts != mo.attempts {
			t.Fatalf("origin %s mismatch: got %+v, want %+v", goOrig.DID, goOrig, mo)
		}
		if (goOrig.EarliestSeq == nil) != (mo.earliestSeq == nil) ||
			(goOrig.EarliestSeq != nil && *goOrig.EarliestSeq != *mo.earliestSeq) {
			t.Fatalf("origin %s earliestSeq = %v, want %v", goOrig.DID, goOrig.EarliestSeq, mo.earliestSeq)
		}
		if (goOrig.LatestSeq == nil) != (mo.latestSeq == nil) ||
			(goOrig.LatestSeq != nil && *goOrig.LatestSeq != *mo.latestSeq) {
			t.Fatalf("origin %s latestSeq = %v, want %v", goOrig.DID, goOrig.LatestSeq, mo.latestSeq)
		}
	}
}

func sortModelEventsDesc(events []modelEvent) {
	slices.SortFunc(events, func(a, b modelEvent) int {
		if b.createdUS > a.createdUS {
			return 1
		}
		if b.createdUS < a.createdUS {
			return -1
		}
		if b.id > a.id {
			return 1
		}
		if b.id < a.id {
			return -1
		}
		return 0
	})
}

func collectAllEvents(t *rapid.T, db *Store, query EventQuery) []Event {
	var all []Event
	for {
		page, err := db.ListEvents(context.Background(), query)
		if err != nil {
			t.Fatalf("ListEvents(%+v): %v", query, err)
		}
		all = append(all, page.Events...)
		if page.NextBeforeID == 0 {
			return all
		}
		query.BeforeID = page.NextBeforeID
	}
}

func collectAllRecords(t *rapid.T, db *Store, query RecordQuery) []IndexedRecord {
	var all []IndexedRecord
	for {
		recs, next, err := db.ListLabeledRecords(context.Background(), query)
		if err != nil {
			t.Fatalf("ListLabeledRecords(%+v): %v", query, err)
		}
		all = append(all, recs...)
		if next == nil {
			return all
		}
		query.Before = *next
	}
}

func collectAllLabelers(t *rapid.T, db *Store, limit int) []Labeler {
	var all []Labeler
	after := ""
	for {
		page, err := db.ListLabelers(context.Background(), LabelerQuery{AfterDID: after, Limit: limit})
		if err != nil {
			t.Fatalf("ListLabelers: %v", err)
		}
		all = append(all, page.Labelers...)
		if page.NextDID == "" {
			return all
		}
		after = page.NextDID
	}
}

func assertEventsMatch(t *rapid.T, scope string, got []Event, want []modelEvent) {
	if len(got) != len(want) {
		t.Fatalf("%s: got %d events, want %d", scope, len(got), len(want))
	}
	for i := range got {
		g, w := got[i], want[i]
		if g.LabelerDID != w.labelerDID || g.SubjectURI != w.subjectURI ||
			g.SubjectCID != w.subjectCID || g.Value != w.value ||
			g.Negated != w.negated || !g.CreatedAt.Equal(w.createdAt) ||
			!bytes.Equal(g.Signature, w.signature) ||
			!bytes.Equal(g.RawCBOR, w.rawCBOR) || g.Sequence != w.sequence {
			t.Fatalf("%s event[%d] mismatch:\n got=%+v\nwant=%+v", scope, i, g, w)
		}
	}
}

func TestStoreStatefulModelProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		dbPath := filepath.Join(t.TempDir(), "model.db")
		storeRaw := rapid.Bool().Draw(rt, "storeRawCBOR")
		storeSig := rapid.Bool().Draw(rt, "storeSignatures")
		db, err := OpenWithOptions(context.Background(), dbPath, Options{
			StoreRawCBOR:    storeRaw,
			StoreSignatures: storeSig,
		})
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = db.Close() }()

		sm := &storeStateMachine{
			t:               t,
			dbPath:          dbPath,
			storeRawCBOR:    storeRaw,
			storeSignatures: storeSig,
			db:              db,
			canonical:       map[modelCanonicalKey]bool{},
			labelers:        map[string]Labeler{},
			delisted:        map[string]bool{},
			origins:         map[string]*modelOrigin{},
			records:         map[string]*modelRecord{},
			gaps:            map[[2]int64]map[string]bool{},
			quarantined:     map[int64]QuarantinedFrame{},
			services:        map[int64]ServiceEvent{},
		}
		rt.Repeat(rapid.StateMachineActions(sm))
	})
}

// TestApplyOriginFramesMetamorphicProperty checks that applying a random
// sequence of origin frames in arbitrary chunk sizes produces the exact same
// database state as applying each frame individually.
func TestApplyOriginFramesMetamorphicProperty(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := context.Background()
		dbSingle, err := Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = dbSingle.Close() }()
		dbBatch, err := Open(ctx, ":memory:")
		if err != nil {
			rt.Fatal(err)
		}
		defer func() { _ = dbBatch.Close() }()

		const did = "did:plc:lbl1"
		for _, db := range []*Store{dbSingle, dbBatch} {
			if err := db.UpsertOrigins(ctx, []Origin{{DID: did}}); err != nil {
				rt.Fatal(err)
			}
		}

		n := rapid.IntRange(1, 20).Draw(rt, "nFrames")
		frames := make([]OriginFrame, n)
		seq := int64(0)
		for i := range n {
			seq += rapid.Int64Range(0, 3).Draw(rt, fmt.Sprintf("f%d.step", i))
			if seq == 0 {
				seq = 1
			}
			var rej string
			var evs []Event
			if rapid.IntRange(0, 4).Draw(rt, fmt.Sprintf("f%d.rej", i)) == 0 {
				rej = "Rejected"
			} else {
				ne := rapid.IntRange(1, 3).Draw(rt, fmt.Sprintf("f%d.ne", i))
				evs = make([]Event, ne)
				for j := range ne {
					evs[j] = genPropEvent(rt, fmt.Sprintf("f%d.e%d", i, j), did)
				}
			}
			frames[i] = OriginFrame{
				DID: did, Seq: seq, Events: evs,
				ReceivedAt: time.Unix(1700000000+int64(i), 0).UTC(), RejectedReason: rej,
			}
		}

		var singleApplied, singleDup int64
		for _, f := range frames {
			a, d, err := dbSingle.ApplyOriginFrame(ctx, f)
			if err != nil {
				rt.Fatal(err)
			}
			singleApplied += a
			singleDup += d
		}

		var batchApplied, batchDup int64
		for pos := 0; pos < len(frames); {
			chunk := rapid.IntRange(1, len(frames)-pos).Draw(rt, fmt.Sprintf("chunk%d", pos))
			a, d, err := dbBatch.ApplyOriginFrames(ctx, frames[pos:pos+chunk])
			if err != nil {
				rt.Fatal(err)
			}
			batchApplied += a
			batchDup += d
			pos += chunk
		}

		if singleApplied != batchApplied || singleDup != batchDup {
			rt.Fatalf("applied/dup single=(%d,%d) batch=(%d,%d)", singleApplied, singleDup, batchApplied, batchDup)
		}
		osSingle, _, _ := dbSingle.GetOrigin(ctx, did)
		osBatch, _, _ := dbBatch.GetOrigin(ctx, did)
		if osSingle.Cursor != osBatch.Cursor || osSingle.LabelsApplied != osBatch.LabelsApplied ||
			osSingle.LabelsDuplicated != osBatch.LabelsDuplicated ||
			osSingle.RejectedMessages != osBatch.RejectedMessages ||
			osSingle.LastError != osBatch.LastError ||
			!osSingle.LastEventAt.Equal(osBatch.LastEventAt) {
			rt.Fatalf("origin state diverged:\nsingle=%+v\nbatch =%+v", osSingle, osBatch)
		}
		evSingle := collectAllEvents(rt, dbSingle, EventQuery{LabelerDID: did, Limit: 50})
		evBatch := collectAllEvents(rt, dbBatch, EventQuery{LabelerDID: did, Limit: 50})
		if len(evSingle) != len(evBatch) {
			rt.Fatalf("event count diverged: single=%d batch=%d", len(evSingle), len(evBatch))
		}
		for i := range evSingle {
			if evSingle[i].SubjectURI != evBatch[i].SubjectURI || evSingle[i].Value != evBatch[i].Value ||
				evSingle[i].Negated != evBatch[i].Negated || !evSingle[i].CreatedAt.Equal(evBatch[i].CreatedAt) {
				rt.Fatalf("event[%d] diverged:\nsingle=%+v\nbatch =%+v", i, evSingle[i], evBatch[i])
			}
		}
	})
}
