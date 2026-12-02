package origin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"labelview/internal/store"
)

func TestRepairUpstreamGapRecoversDroppedLabel(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "gap.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	fake := &fakeLabeler{t: t}
	fake.add(47118934, map[string]any{
		"ver": 1, "src": originADID, "uri": "did:plc:acct-before",
		"val": "porn", "cts": "2026-12-02T05:43:58.671Z",
	})
	fake.add(47118935, map[string]any{
		"ver": 1, "src": originADID, "uri": "did:plc:khxupgqeqkt5mmumemf2qrtt",
		"val": "!takedown", "cts": "2026-12-02T05:44:00.031Z",
	})
	fake.add(47118936, map[string]any{
		"ver": 1, "src": originADID, "uri": "did:plc:acct-after",
		"val": "sexual", "cts": "2026-12-02T05:44:00.373Z",
	})
	fake.add(47118937, map[string]any{
		"ver": 1, "src": originADID, "uri": "did:plc:acct-later",
		"val": "porn", "cts": "2026-12-02T05:44:01.000Z",
	})

	originServer := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer originServer.Close()
	resolver := &fakeResolver{documents: map[string]map[string]any{
		originADID: labelerDocument(originServer.URL),
	}}
	resolverServer := httptest.NewServer(http.HandlerFunc(resolver.handler))
	defer resolverServer.Close()

	// Seed origin with historical backfill cursor still at 100.
	base := time.Date(2026, 12, 2, 5, 0, 0, 0, time.UTC)
	if err := db.UpsertOrigins(ctx, []store.Origin{{DID: originADID, Endpoint: originServer.URL}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrames(ctx, []store.OriginFrame{{
		DID: originADID, Seq: 100, ReceivedAt: base,
		Events: []store.Event{{
			UpstreamSequence: 100, BatchPosition: 0, LabelerDID: originADID,
			SubjectURI: "did:plc:old", Value: "spam", CreatedAt: base,
		}},
	}}); err != nil {
		t.Fatal(err)
	}

	engine, err := New(Config{
		DIDResolver:  resolverServer.URL,
		AllowPrivate: true,
		Logger:       quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}

	applied, err := engine.RepairUpstreamGap(ctx, originADID, 47118934, 47118936)
	if err != nil {
		t.Fatalf("RepairUpstreamGap: %v", err)
	}
	if applied != 1 {
		t.Fatalf("applied = %d, want 1", applied)
	}

	// Only seq 47118935 should be recovered; 47118936 and 47118937 must not be written.
	recovered, err := db.ListEvents(ctx, store.EventQuery{Subject: "did:plc:khxupgqeqkt5mmumemf2qrtt", Limit: 10})
	if err != nil || len(recovered.Events) != 1 || recovered.Events[0].Value != "!takedown" || recovered.Events[0].UpstreamSequence != 47118935 {
		t.Fatalf("recovered events = %+v, %v", recovered.Events, err)
	}
	afterEvents, err := db.ListEvents(ctx, store.EventQuery{Subject: "did:plc:acct-after", Limit: 10})
	if err != nil || len(afterEvents.Events) != 0 {
		t.Fatalf("unexpected boundary event stored: %+v, %v", afterEvents.Events, err)
	}

	// Backfill cursor must remain at 100.
	originRow, found, err := db.GetOrigin(ctx, originADID)
	if err != nil || !found || originRow.Cursor != 100 {
		t.Fatalf("origin cursor changed: %+v (found=%v err=%v)", originRow, found, err)
	}
}

func TestRepairUpstreamGapSparseCooldownAndSpanCap(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "sparse.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Sparse labeler: seq 10 jumps directly to seq 12 (seq 11 never existed).
	var dials atomic.Int32
	fake := &fakeLabeler{t: t}
	fake.add(12, map[string]any{
		"ver": 1, "src": originADID, "uri": "did:plc:acct12",
		"val": "spam", "cts": "2026-12-02T05:44:00.000Z",
	})
	originServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dials.Add(1)
		fake.handler(w, r)
	}))
	defer originServer.Close()
	resolver := &fakeResolver{documents: map[string]map[string]any{
		originADID: labelerDocument(originServer.URL),
	}}
	resolverServer := httptest.NewServer(http.HandlerFunc(resolver.handler))
	defer resolverServer.Close()

	if err := db.UpsertOrigins(ctx, []store.Origin{{DID: originADID, Endpoint: originServer.URL}}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 2, 6, 0, 0, 0, time.UTC)
	engine, err := New(Config{
		DIDResolver:  resolverServer.URL,
		AllowPrivate: true,
		Logger:       quietLogger(),
	}, db)
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return now }

	// Huge span (> maxUpstreamGapSpan, e.g. timestamp-sequenced labelers) never queues or dials.
	engine.EnqueueUpstreamGap(originADID, 1000, 1000+maxUpstreamGapSpan+2)
	if len(engine.gapQueue) != 0 {
		t.Fatalf("oversized gap was queued: len=%d", len(engine.gapQueue))
	}
	if _, err := engine.RepairUpstreamGap(ctx, originADID, 1000, 1000+maxUpstreamGapSpan+2); err != nil {
		t.Fatalf("oversized RepairUpstreamGap: %v", err)
	}
	if dials.Load() != 0 {
		t.Fatalf("oversized gap dialed origin %d times", dials.Load())
	}

	// Probing a genuinely sparse gap records a cooldown so follow-up gaps are suppressed.
	applied, err := engine.RepairUpstreamGap(ctx, originADID, 10, 12)
	if err != nil || applied != 0 {
		t.Fatalf("sparse RepairUpstreamGap = (%d, %v), want (0, nil)", applied, err)
	}
	if dials.Load() != 1 {
		t.Fatalf("dials = %d, want 1", dials.Load())
	}
	if !engine.inGapCooldown(originADID) {
		t.Fatal("expected sparse origin to enter gap cooldown")
	}
	engine.EnqueueUpstreamGap(originADID, 12, 14)
	if len(engine.gapQueue) != 0 {
		t.Fatalf("gap queued while in sparse cooldown: len=%d", len(engine.gapQueue))
	}

	// After cooldown elapses, gaps can be queued again.
	now = now.Add(gapSparseCooldownBase + time.Second)
	engine.EnqueueUpstreamGap(originADID, 12, 14)
	if len(engine.gapQueue) != 1 {
		t.Fatalf("gap not queued after cooldown expired: len=%d", len(engine.gapQueue))
	}
}
