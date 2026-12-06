package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAccountDeactivationReactivationAndDeletion(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, filepath.Join(t.TempDir(), "lifecycle.db"))

	const (
		labeler   = "did:plc:lbl1"
		alice     = "did:plc:alice111111111111111111"
		aliceProf = "at://" + alice + "/app.bsky.actor.profile/self"
		alicePost = "at://" + alice + "/app.bsky.feed.post/3k1"
		bob       = "did:plc:bob22222222222222222222"
		bobPost   = "at://" + bob + "/app.bsky.feed.post/3k2"
	)
	base := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	if err := db.ApplyFrames(ctx, []Frame{
		{
			Sequence: 1, ReceivedAt: base,
			Events: []Event{
				{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: labeler, SubjectURI: alice, Value: "spam", CreatedAt: base},
				{UpstreamSequence: 1, BatchPosition: 1, LabelerDID: labeler, SubjectURI: aliceProf, Value: "alice-only", CreatedAt: base},
				{UpstreamSequence: 1, BatchPosition: 2, LabelerDID: labeler, SubjectURI: alicePost, SubjectCID: "bafyalice", Value: "spam", CreatedAt: base.Add(time.Second)},
				{UpstreamSequence: 1, BatchPosition: 3, LabelerDID: labeler, SubjectURI: bob, Value: "spam", CreatedAt: base.Add(2 * time.Second)},
				{UpstreamSequence: 1, BatchPosition: 4, LabelerDID: labeler, SubjectURI: bobPost, SubjectCID: "bafybob", Value: "spam", CreatedAt: base.Add(3 * time.Second)},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Enrich Alice's post record with live CID & createdAt before deactivation.
	if err := db.SaveRecordLookups(ctx, []RecordLookupResult{{
		URI:       alicePost,
		Status:    RecordLookupLive,
		CID:       "bafyalice",
		CreatedAt: "2026-12-06T11:59:00Z",
		SortKey:   "2026-12-06T11:59:00",
		Next:      base.Add(-time.Minute), // due immediately to test DueRecords filtering
	}}); err != nil {
		t.Fatal(err)
	}

	// 1. Deactivate Alice: all read endpoints and DueRecords must hide Alice while keeping Bob.
	if err := db.DeactivateAccount(ctx, alice, base.Add(5*time.Second), 1000); err != nil {
		t.Fatal(err)
	}
	if cur, err := db.JetstreamCursor(ctx); err != nil || cur != 1000 {
		t.Fatalf("JetstreamCursor = (%d, %v), want 1000", cur, err)
	}
	if recs, _, err := db.ListLabeledRecords(ctx, RecordQuery{DID: alice, Limit: 10}); err != nil || len(recs) != 0 {
		t.Fatalf("deactivated ListLabeledRecords = %+v, %v", recs, err)
	}
	if cols, err := db.ListRepoCollections(ctx, alice, false); err != nil || len(cols) != 0 {
		t.Fatalf("deactivated ListRepoCollections = %+v, %v", cols, err)
	}
	if page, err := db.ListEvents(ctx, EventQuery{Subject: alice, Limit: 10}); err != nil || len(page.Events) != 0 {
		t.Fatalf("deactivated ListEvents(Subject=DID) = %+v, %v", page.Events, err)
	}
	if page, err := db.ListEvents(ctx, EventQuery{Subject: alicePost, Limit: 10}); err != nil || len(page.Events) != 0 {
		t.Fatalf("deactivated ListEvents(Subject=post) = %+v, %v", page.Events, err)
	}
	if page, err := db.ListEvents(ctx, EventQuery{LabelerDID: labeler, Limit: 10}); err != nil || len(page.Events) != 2 {
		t.Fatalf("deactivated ListEvents(LabelerDID) = %d events (%v), want only Bob's 2", len(page.Events), err)
	}
	if accts, _, err := db.ListLabeledAccounts(ctx, AccountQuery{LabelerDID: labeler, Value: "spam", Limit: 10}); err != nil || len(accts) != 1 || accts[0].DID != bob {
		t.Fatalf("deactivated ListLabeledAccounts = %+v, %v, want only Bob", accts, err)
	}
	if targets, _, err := db.ListActiveTargets(ctx, TargetQuery{LabelerDID: labeler, Value: "spam", Limit: 10, Now: base.Add(10 * time.Second)}); err != nil || len(targets) != 2 {
		t.Fatalf("deactivated ListActiveTargets = %+v, %v, want only Bob's 2 targets", targets, err)
	}
	due, err := db.DueRecords(ctx, base.Add(10*time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, uri := range due {
		if strings.Contains(uri, alice) {
			t.Fatalf("DueRecords included deactivated account record: %s", uri)
		}
	}

	// Labels arriving while deactivated are still ingested silently so reactivation needs no backfill.
	// New record labels for a deactivated account must also start parked so DueRecords stays O(1).
	const alicePostWhileAway = "at://" + alice + "/app.bsky.feed.post/3k3"
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 2, ReceivedAt: base.Add(6 * time.Second),
		Events: []Event{
			{
				UpstreamSequence: 2, BatchPosition: 0, LabelerDID: labeler,
				SubjectURI: alice, Value: "while-away", CreatedAt: base.Add(6 * time.Second),
			},
			{
				UpstreamSequence: 2, BatchPosition: 1, LabelerDID: labeler,
				SubjectURI: alicePostWhileAway, Value: "while-away", CreatedAt: base.Add(6 * time.Second),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if page, err := db.ListEvents(ctx, EventQuery{Subject: alice, Limit: 10}); err != nil || len(page.Events) != 0 {
		t.Fatalf("event ingested while deactivated leaked: %+v, %v", page.Events, err)
	}
	dueWhileAway, err := db.DueRecords(ctx, base.Add(10*time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, uri := range dueWhileAway {
		if strings.Contains(uri, alice) {
			t.Fatalf("DueRecords included newly-labeled deactivated record: %s", uri)
		}
	}

	// Reopening the database must reload deactivated_accounts into the in-memory cache.
	dbPath := filepath.Join(t.TempDir(), "reopen.db")
	db2 := openTestStore(t, dbPath)
	if err := db2.DeactivateAccount(ctx, alice, base, 500); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db2Reopened := openTestStore(t, dbPath)
	if deact, err := db2Reopened.IsAccountDeactivated(ctx, alice); err != nil || !deact {
		t.Fatalf("IsAccountDeactivated after reopen = (%v, %v), want (true, nil)", deact, err)
	}

	// 2. Reactivate Alice: all stored rows (including labels applied while away) return immediately.
	wasDeactivated, err := db.ActivateAccount(ctx, alice, 2000)
	if err != nil || !wasDeactivated {
		t.Fatalf("ActivateAccount = (%v, %v), want (true, nil)", wasDeactivated, err)
	}
	// Second activation is a fast no-op.
	wasDeactivated, err = db.ActivateAccount(ctx, alice, 2500)
	if err != nil || wasDeactivated {
		t.Fatalf("repeat ActivateAccount = (%v, %v), want (false, nil)", wasDeactivated, err)
	}
	// Unenriched post labeled while away is immediately due for Slingshot enrichment;
	// already-enriched post keeps its CID without hammering Slingshot immediately.
	dueAfterReactivate, err := db.DueRecords(ctx, time.Now().UTC().Add(time.Minute), 10)
	if err != nil {
		t.Fatal(err)
	}
	foundWhileAway := false
	for _, uri := range dueAfterReactivate {
		if uri == alicePostWhileAway {
			foundWhileAway = true
		}
		if uri == alicePost {
			t.Fatalf("already-enriched reactivated post %s should wait for normal refresh window", alicePost)
		}
	}
	if !foundWhileAway {
		t.Fatalf("expected unenriched reactivated post %s in DueRecords, got %v", alicePostWhileAway, dueAfterReactivate)
	}
	recs, _, err := db.ListLabeledRecords(ctx, RecordQuery{DID: alice, Collection: "app.bsky.feed.post", Limit: 10})
	if err != nil || len(recs) != 2 {
		t.Fatalf("reactivated ListLabeledRecords(post) = %+v, %v, want 2", recs, err)
	}
	foundOriginal := false
	for _, r := range recs {
		if r.URI == alicePost && r.CID == "bafyalice" && r.CreatedAt == "2026-12-06T11:59:00Z" {
			foundOriginal = true
		}
	}
	if !foundOriginal {
		t.Fatalf("reactivated ListLabeledRecords lost original CID/createdAt: %+v", recs)
	}
	if allRecs, _, err := db.ListLabeledRecords(ctx, RecordQuery{DID: alice, Limit: 10}); err != nil || len(allRecs) != 3 {
		t.Fatalf("reactivated ListLabeledRecords(all) = %+v, %v, want 3", allRecs, err)
	}
	if page, err := db.ListEvents(ctx, EventQuery{Subject: alice, Limit: 10}); err != nil || len(page.Events) != 3 {
		t.Fatalf("reactivated ListEvents(Subject=alice) = %d (%v), want 3", len(page.Events), err)
	}

	// 3. Delete Alice permanently: purge all of Alice's rows while keeping Bob intact.
	deletedEvents, err := db.DeleteAccount(ctx, alice, 3000)
	if err != nil || deletedEvents != 5 {
		t.Fatalf("DeleteAccount(alice) = (%d, %v), want (5, nil)", deletedEvents, err)
	}
	// Deleting an already-gone DID is a no-op.
	if n, err := db.DeleteAccount(ctx, alice, 3500); err != nil || n != 0 {
		t.Fatalf("repeat DeleteAccount(alice) = (%d, %v), want (0, nil)", n, err)
	}

	// Verify zero rows remain for Alice across every table.
	var remaining int64
	for name, q := range map[string]struct {
		sql  string
		args []any
	}{
		"label_events_did":    {`SELECT count(*) FROM label_events WHERE subject_uri = ?`, []any{alice}},
		"label_events_rec":    {`SELECT count(*) FROM label_events WHERE subject_uri >= ? AND subject_uri < ?`, []any{"at://" + alice + "/", "at://" + alice + "0"}},
		"account_label_state": {`SELECT count(*) FROM account_label_state WHERE account_did = ?`, []any{alice}},
		"labeled_records":     {`SELECT count(*) FROM labeled_records WHERE repo = ?`, []any{alice}},
		"deactivated":         {`SELECT count(*) FROM deactivated_accounts WHERE did = ?`, []any{alice}},
	} {
		if err := db.readDB.QueryRowContext(ctx, q.sql, q.args...).Scan(&remaining); err != nil || remaining != 0 {
			t.Fatalf("%s remaining for deleted alice = %d (%v), want 0", name, remaining, err)
		}
	}

	// Bob's data and labeler_values summary counts must be intact and decremented accurately.
	if accts, _, err := db.ListLabeledAccounts(ctx, AccountQuery{LabelerDID: labeler, Value: "spam", Limit: 10}); err != nil || len(accts) != 1 || accts[0].DID != bob {
		t.Fatalf("ListLabeledAccounts after deleting alice = %+v, %v", accts, err)
	}
	vals, _, err := db.ListLabelerValues(ctx, LabelerValueQuery{LabelerDID: labeler, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(vals) != 1 || vals[0].Value != "spam" || vals[0].AppliedCount != 2 {
		t.Fatalf("labeler_values after deleting alice = %+v, want only spam(applied=2)", vals)
	}
}

func TestAccountLifecycleQueryPlans(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")

	const did = "did:plc:alice111111111111111111"
	profileURI := "at://" + did + "/app.bsky.actor.profile/self"
	prefixStart := "at://" + did + "/"
	prefixEnd := "at://" + did + "0"

	checkNoScan := func(name, query string, args ...any) {
		t.Helper()
		rows, err := db.db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
		if err != nil {
			t.Fatalf("%s: EXPLAIN QUERY PLAN: %v", name, err)
		}
		defer rows.Close()
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		joined := strings.Join(details, " | ")
		if strings.Contains(joined, "SCAN ") {
			t.Fatalf("%s: query plan performs a table scan: %q", name, joined)
		}
	}

	// Verify migration 00016 removed all event triggers on label_events.
	var triggerCount int
	if err := db.db.QueryRowContext(ctx,
		`SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'label_events'`).Scan(&triggerCount); err != nil || triggerCount != 0 {
		t.Fatalf("expected 0 triggers on label_events, got %d (%v)", triggerCount, err)
	}

	checkNoScan("collect_record_deltas", `
		SELECT labeler_id, value,
			sum(CASE WHEN negated = 0 THEN 1 ELSE 0 END),
			sum(CASE WHEN negated != 0 THEN 1 ELSE 0 END),
			max(CASE WHEN subject_uri = ? THEN 1 ELSE 0 END)
		FROM label_events
		WHERE subject_uri >= ? AND subject_uri < ?
		GROUP BY labeler_id, value`, profileURI, prefixStart, prefixEnd)
	checkNoScan("delete_account_label_state",
		`DELETE FROM account_label_state WHERE labeler_id = ? AND value_id = ? AND account_did = ?`,
		1, 1, did)
	checkNoScan("delete_did_events",
		`DELETE FROM label_events WHERE subject_uri = ?`, did)
	checkNoScan("delete_record_events",
		`DELETE FROM label_events WHERE subject_uri >= ? AND subject_uri < ?`, prefixStart, prefixEnd)
	checkNoScan("delete_labeled_records",
		`DELETE FROM labeled_records WHERE repo = ?`, did)
	checkNoScan("park_labeled_records",
		`UPDATE labeled_records SET next_lookup = ? WHERE repo = ? AND next_lookup != ?`,
		parkedLookup, did, parkedLookup)
	checkNoScan("due_records",
		`SELECT uri FROM labeled_records WHERE next_lookup <= ? ORDER BY next_lookup, id LIMIT 50`,
		1000)
	checkNoScan("list_labeler_events_filtered", `
		SELECT e.id FROM label_events e
		WHERE e.labeler_id = ? AND NOT EXISTS (
			SELECT 1 FROM deactivated_accounts d
			WHERE d.did = CASE
				WHEN e.subject_uri GLOB 'at://did:*/*'
				THEN substr(e.subject_uri, 6, instr(substr(e.subject_uri, 6), '/') - 1)
				ELSE e.subject_uri
			END
		)
		ORDER BY e.created_sec DESC, e.created_nsec DESC, e.created_sub DESC, e.id DESC
		LIMIT 51`, 1)
}
