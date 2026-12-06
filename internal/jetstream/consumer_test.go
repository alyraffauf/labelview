package jetstream

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"labelview/internal/store"
)

func TestConsumerHandlesAccountLifecycleAndCursorResume(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "jetstream.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const (
		labeler   = "did:plc:lbl1"
		alice     = "did:plc:alice111111111111111111"
		bob       = "did:plc:bob22222222222222222222"
		suspended = "did:plc:susp3333333333333333333"
	)
	base := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrame(ctx, store.Frame{
		Sequence: 1, ReceivedAt: base,
		Events: []store.Event{
			{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: labeler, SubjectURI: alice, Value: "spam", CreatedAt: base},
			{UpstreamSequence: 1, BatchPosition: 1, LabelerDID: labeler, SubjectURI: bob, Value: "spam", CreatedAt: base},
			{UpstreamSequence: 1, BatchPosition: 2, LabelerDID: labeler, SubjectURI: suspended, Value: "!takedown", CreatedAt: base},
		},
	}); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var queries []string
	var connCount int
	secondBatchGate := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.RawQuery)
		connCount++
		thisConn := connCount
		mu.Unlock()

		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		send := func(v any) {
			raw, _ := json.Marshal(v)
			_ = conn.Write(r.Context(), websocket.MessageText, raw)
		}
		if thisConn == 1 {
			// Deactivate Alice, takedown Suspended (must stay visible), delete Bob, then disconnect.
			send(map[string]any{
				"did": alice, "time_us": int64(20_000_000), "kind": "account",
				"account": map[string]any{"active": false, "did": alice, "status": "deactivated", "time": "2026-12-06T12:01:00Z"},
			})
			send(map[string]any{
				"did": suspended, "time_us": int64(21_000_000), "kind": "account",
				"account": map[string]any{"active": false, "did": suspended, "status": "takendown", "time": "2026-12-06T12:01:01Z"},
			})
			send(map[string]any{
				"did": bob, "time_us": int64(22_000_000), "kind": "account",
				"account": map[string]any{"active": false, "did": bob, "status": "deleted", "time": "2026-12-06T12:01:02Z"},
			})
			// Identity frame should advance time_us via fast scan without JSON decoding.
			send(map[string]any{
				"did": "did:plc:ident999999999999999999", "time_us": int64(23_000_000), "kind": "identity",
				"identity": map[string]any{"did": "did:plc:ident999999999999999999", "handle": "example.bsky.social"},
			})
			// Close connection after a brief pause so consumer processes and reconnects with cursor.
			time.Sleep(150 * time.Millisecond)
			_ = conn.Close(websocket.StatusGoingAway, "rotate")
			return
		}
		// Second connection: wait until test checks deactivated state, then reactivate Alice.
		<-secondBatchGate
		send(map[string]any{
			"did": alice, "time_us": int64(30_000_000), "kind": "account",
			"account": map[string]any{"active": true, "did": alice, "time": "2026-12-06T12:02:00Z"},
		})
		<-r.Context().Done()
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/subscribe"
	consumer, err := New(wsURL, db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(ctx)
	}()

	waitFor := func(desc string, fn func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if fn() {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", desc)
	}

	// Wait until first batch is applied and consumer reconnects with persisted cursor.
	waitFor("first batch applied and reconnected", func() bool {
		mu.Lock()
		n := len(queries)
		mu.Unlock()
		if n < 2 {
			return false
		}
		aliceDeact, _ := db.IsAccountDeactivated(ctx, alice)
		bobPage, _ := db.ListEvents(ctx, store.EventQuery{Subject: bob, Limit: 5})
		return aliceDeact && len(bobPage.Events) == 0
	})

	// Alice must be hidden while deactivated; Suspended (!takedown) must stay visible.
	if page, err := db.ListEvents(ctx, store.EventQuery{Subject: alice, Limit: 5}); err != nil || len(page.Events) != 0 {
		t.Fatalf("deactivated alice events = %+v, %v", page.Events, err)
	}
	if page, err := db.ListEvents(ctx, store.EventQuery{Subject: suspended, Limit: 5}); err != nil || len(page.Events) != 1 {
		t.Fatalf("takendown account events = %+v, %v, want 1", page.Events, err)
	}

	// Verify wantedCollections filter on conn 1 and cursor resume on conn 2.
	mu.Lock()
	q1, q2 := queries[0], queries[1]
	mu.Unlock()
	if !strings.Contains(q1, "wantedCollections="+wantedCollectionFilter) || strings.Contains(q1, "cursor=") {
		t.Fatalf("unexpected initial Jetstream query: %q", q1)
	}
	if !strings.Contains(q2, "cursor=18000000") {
		t.Fatalf("expected reconnect cursor=18000000 (23s - 5s overlap), got %q", q2)
	}

	// Reactivate Alice and verify her labels reappear immediately.
	close(secondBatchGate)
	waitFor("alice reactivated", func() bool {
		page, err := db.ListEvents(ctx, store.EventQuery{Subject: alice, Limit: 5})
		return err == nil && len(page.Events) == 1
	})

	cancel()
	<-done
}
