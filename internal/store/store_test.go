package store

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
)

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	db, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestBindRelayImmutability(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	if err := db.BindRelay(ctx, "https://relay.example"); err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, "https://relay.example"); err != nil {
		t.Fatal(err)
	}
	if err := db.BindRelay(ctx, "https://other.example"); !errors.Is(err, ErrRelayMismatch) {
		t.Fatalf("mismatched relay error = %v, want ErrRelayMismatch", err)
	}
}

func TestOpenConfiguresSQLitePragmas(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, filepath.Join(t.TempDir(), "pragmas.db"))

	var journalMode string
	var synchronous, tempStore int
	if err := db.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode); err != nil {
		t.Fatal(err)
	}
	if err := db.db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous); err != nil {
		t.Fatal(err)
	}
	if err := db.db.QueryRowContext(ctx, "PRAGMA temp_store").Scan(&tempStore); err != nil {
		t.Fatal(err)
	}
	if strings.ToLower(journalMode) != "wal" || synchronous != 1 || tempStore != 1 {
		t.Fatalf("pragmas = journal_mode=%q synchronous=%d temp_store=%d, want wal/1/1",
			journalMode, synchronous, tempStore)
	}
	var queryOnly int
	if err := db.readDB.QueryRowContext(ctx, "PRAGMA query_only").Scan(&queryOnly); err != nil {
		t.Fatal(err)
	}
	if queryOnly != 1 || db.readDB == db.db {
		t.Fatalf("read pool not configured read-only: query_only=%d sameDB=%v", queryOnly, db.readDB == db.db)
	}
}

// TestConcurrentReadersDuringWriteTx verifies file-backed WAL reads execute
// concurrently on the dedicated read pool without waiting behind an active
// writer transaction on s.db.
func TestConcurrentReadersDuringWriteTx(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, filepath.Join(t.TempDir(), "concurrent.db"))
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrame(ctx, Frame{
		Sequence: 1, ReceivedAt: base,
		Events: []Event{{
			UpstreamSequence: 1, LabelerDID: "did:plc:lbl", SubjectURI: "did:plc:acct",
			Value: "spam", CreatedAt: base,
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Hold an active write lock on the single writer connection.
	conn, err := db.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK") }()

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := db.ListEvents(readCtx, EventQuery{LabelerDID: "did:plc:lbl", Limit: 10}); err != nil {
				errs <- err
				return
			}
			if _, _, err := db.ListActiveTargets(readCtx, TargetQuery{LabelerDID: "did:plc:lbl", Value: "spam", Limit: 10}); err != nil {
				errs <- err
				return
			}
			if _, _, err := db.ListLabelerValues(readCtx, LabelerValueQuery{LabelerDID: "did:plc:lbl", Limit: 10}); err != nil {
				errs <- err
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reader blocked or failed during write tx: %v", err)
	}
}

// TestRejectedOriginFrameAppliesNoEvents is a regression test ensuring that an
// OriginFrame carrying RejectedReason advances the origin cursor and counts
// the rejection without persisting any attached Events.
func TestRejectedOriginFrameAppliesNoEvents(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	const did = "did:plc:origin"
	if err := db.UpsertOrigins(ctx, []Origin{{DID: did}}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	applied, dup, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID:            did,
		Seq:            1,
		ReceivedAt:     now,
		RejectedReason: "UndecodableLabel: bad",
		Events: []Event{{
			UpstreamSequence: 1, LabelerDID: did, SubjectURI: "did:plc:subj",
			Value: "spam", CreatedAt: now,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied != 0 || dup != 0 {
		t.Fatalf("rejected frame applied=%d dup=%d, want 0/0", applied, dup)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: did})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("rejected frame persisted events: %+v, %v", page, err)
	}
	orig, ok, err := db.GetOrigin(ctx, did)
	if err != nil || !ok || orig.Cursor != 1 || orig.RejectedMessages != 1 {
		t.Fatalf("origin = %+v, %v, %v", orig, ok, err)
	}
}

// TestEmptyLabelerDIDRollsBackFrame is a regression test ensuring that an event
// with an empty LabelerDID is rejected and rolls back the entire frame.
func TestEmptyLabelerDIDRollsBackFrame(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	err := db.ApplyFrame(ctx, Frame{
		Sequence:   1,
		ReceivedAt: now,
		Events: []Event{
			{LabelerDID: "did:plc:good", SubjectURI: "did:plc:s1", Value: "spam", CreatedAt: now, BatchPosition: 0},
			{LabelerDID: "", SubjectURI: "did:plc:s2", Value: "spam", CreatedAt: now, BatchPosition: 1},
		},
	})
	if err == nil {
		t.Fatal("expected empty LabelerDID to fail and roll back frame")
	}
	st, err := db.State(ctx)
	if err != nil || st.Cursor != 0 {
		t.Fatalf("cursor advanced after rollback: %+v, %v", st, err)
	}
	page, err := db.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:good"})
	if err != nil || len(page.Events) != 0 {
		t.Fatalf("rolled-back frame persisted events: %+v, %v", page, err)
	}
}

// TestUpgradeFromV1 checks the real schema upgrade path from migration v1
// through v7 compact integer timestamps, preserving events, expires_at,
// signatures, record queueing, sub-nanosecond ordering, and canonical dedup.
func TestUpgradeFromV1(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	rawDB, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, rawDB, migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 1); err != nil {
		t.Fatal(err)
	}
	createdAt := "2026-01-01T12:00:00.500000000Z"
	expiresAt := "2026-06-01T00:00:00.125000000Z"
	sig := []byte{0xde, 0xad, 0xbe, 0xef}
	const oldPost = "at://did:plc:old-b/app.bsky.feed.post/one"
	for i, uri := range []string{"did:plc:old-a", oldPost} {
		var exp any
		var rowSig any
		if i == 1 {
			exp = expiresAt
			rowSig = sig
		}
		if _, err := rawDB.ExecContext(ctx, `
			INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_did,
				subject_uri, subject_cid, value, negated, created_at, expires_at, received_at, signature)
			VALUES (?, ?, ?, 'did:plc:labeler', ?, '', 'old', 0, ?, ?, '2026-01-01T13:00:00.000000000Z', ?)`,
			100+i, int64(10+i), i, uri, createdAt, exp, rowSig); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded := openTestStore(t, path)
	due, err := upgraded.DueRecords(ctx, time.Now(), 10)
	if err != nil || len(due) != 1 || due[0] != oldPost {
		t.Fatalf("upgrade lost historical record: %v %v", due, err)
	}
	page, err := upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("upgraded rows = %+v, %v", page, err)
	}
	wantExp := time.Date(2026, 6, 1, 0, 0, 0, 125000000, time.UTC)
	if page.Events[0].SubjectURI != oldPost || page.Events[0].ExpiresAt == nil || !page.Events[0].ExpiresAt.Equal(wantExp) || string(page.Events[0].Signature) != string(sig) {
		t.Fatalf("upgraded event metadata = %+v, want expires=%v sig=%x", page.Events[0], wantExp, sig)
	}
	if page.Events[1].ExpiresAt != nil || len(page.Events[1].Signature) != 0 {
		t.Fatalf("upgraded event with NULL expires/sig = %+v", page.Events[1])
	}

	// Fresh sub-nanosecond row orders cleanly against migrated rows.
	createdAtTime, err := time.Parse(time.RFC3339, "2026-01-01T12:00:00.5000000005Z")
	if err != nil {
		t.Fatal(err)
	}
	if err := upgraded.ApplyFrame(ctx, Frame{Sequence: 200, ReceivedAt: time.Now(), Events: []Event{{
		LabelerDID: "did:plc:labeler", SubjectURI: "did:plc:old-c", Value: "new",
		CreatedAt: createdAtTime, CreatedKey: "2026-01-01T12:00:00.5000000005",
	}}}); err != nil {
		t.Fatal(err)
	}
	// Canonical duplicate against a migrated v1 row must collapse.
	dup := Event{
		Sequence: 201, UpstreamSequence: 10, BatchPosition: 0, LabelerDID: "did:plc:labeler",
		SubjectURI: "did:plc:old-a", Value: "old",
		CreatedAt: time.Date(2026, 1, 1, 12, 0, 0, 500000000, time.UTC),
	}
	if err := upgraded.ApplyFrame(ctx, Frame{Sequence: 201, ReceivedAt: time.Now(), Events: []Event{dup}}); err != nil {
		t.Fatal(err)
	}
	page, err = upgraded.ListEvents(ctx, EventQuery{LabelerDID: "did:plc:labeler", Limit: 10})
	if err != nil || len(page.Events) != 3 || page.Events[0].Value != "new" {
		t.Fatalf("upgraded events = %+v, %v", page, err)
	}
}

func TestStatsAggregation(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, ":memory:")
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if err := db.UpsertLabelers(ctx, []Labeler{{DID: "did:plc:lbl1", Endpoint: "https://lbl1.example", Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:lbl1", Endpoint: "https://lbl1.example"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrame(ctx, OriginFrame{
		DID: "did:plc:lbl1", Seq: 1, ReceivedAt: base,
		Events: []Event{
			{UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:lbl1", SubjectURI: "did:plc:u1", Value: "spam", CreatedAt: base},
			{UpstreamSequence: 1, BatchPosition: 1, LabelerDID: "did:plc:lbl1", SubjectURI: "did:plc:u1", Value: "spam", Negated: true, CreatedAt: base.Add(time.Minute)},
		},
	}); err != nil {
		t.Fatal(err)
	}

	st, err := db.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.DatabaseBytes <= 0 || st.RegisteredLabelers != 1 || st.EnabledLabelers != 1 ||
		st.TotalAppliedEvents != 1 || st.TotalNegatedEvents != 1 ||
		st.TotalLabelerValues != 1 || st.UniqueValueNames != 1 ||
		st.OriginLabelsApplied != 2 ||
		len(st.TopLabelers) != 1 || st.TopLabelers[0].DID != "did:plc:lbl1" ||
		len(st.TopValues) != 1 || st.TopValues[0].Value != "spam" {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestCompactStorageV2FeaturesAndQueryPlans(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "compact.db")

	// Fresh database enables incremental auto_vacuum automatically.
	db, err := OpenWithOptions(ctx, dbPath, Options{
		StoreRawCBOR:       false,
		StoreSignatures:    false,
		StoreQuarantineRaw: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var autoVacuum int
	if err := db.db.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&autoVacuum); err != nil || autoVacuum != 2 {
		t.Fatalf("fresh DB auto_vacuum = %d (%v), want 2 (INCREMENTAL)", autoVacuum, err)
	}

	// ApplyFrames batches multiple relay frames atomically.
	base := time.Date(2026, 6, 1, 12, 0, 0, 123456000, time.UTC)
	if err := db.ApplyFrames(ctx, []Frame{
		{
			Sequence: 10, ReceivedAt: base,
			Events: []Event{{
				UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:lbl1",
				SubjectURI: "at://did:plc:repo1/app.bsky.feed.post/3k1", Value: "spam",
				CreatedAt: base, CreatedKey: "2026-06-01T12:00:00.123456",
			}},
		},
		{
			Sequence: 11, ReceivedAt: base.Add(time.Second),
			Events: []Event{{
				UpstreamSequence: 2, BatchPosition: 0, LabelerDID: "did:plc:lbl1",
				SubjectURI: "did:plc:acct1", Value: "spam",
				CreatedAt: base.Add(time.Second),
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	st, err := db.State(ctx)
	if err != nil || st.Cursor != 11 {
		t.Fatalf("state after ApplyFrames = %+v, %v", st, err)
	}

	// QuarantineFrame persists raw when StoreQuarantineRaw=true, and reopening
	// with StoreQuarantineRaw=false prunes existing payloads and omits new ones.
	if err := db.QuarantineFrame(ctx, Quarantine{
		Sequence: 12, Reason: "BadFrame", Raw: []byte("raw-cbor-bytes"), ReceivedAt: base,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := OpenWithOptions(ctx, dbPath, Options{
		StoreRawCBOR:       false,
		StoreSignatures:    false,
		StoreQuarantineRaw: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if err := db2.QuarantineFrame(ctx, Quarantine{
		Sequence: 13, Reason: "BadFrame2", Raw: []byte("more-raw"), ReceivedAt: base,
	}); err != nil {
		t.Fatal(err)
	}
	qframes, err := db2.ListQuarantinedFrames(ctx)
	if err != nil || len(qframes) != 2 {
		t.Fatalf("quarantined = %+v, %v", qframes, err)
	}
	for _, qf := range qframes {
		if len(qf.Raw) != 0 {
			t.Fatalf("quarantined seq %d still has %d raw bytes", qf.Sequence, len(qf.Raw))
		}
	}

	// Verify Vacuum and IncrementalVacuum both succeed.
	if err := db2.Vacuum(ctx); err != nil {
		t.Fatalf("Vacuum: %v", err)
	}
	if err := db2.IncrementalVacuum(ctx, 100); err != nil {
		t.Fatalf("IncrementalVacuum: %v", err)
	}

	// Verify labeled_records queries use indexes on VIRTUAL repo and collection_id.
	for name, q := range map[string]struct {
		sql   string
		index string
		args  []any
	}{
		"repo_sort": {
			sql: `SELECT r.id FROM labeled_records r
				WHERE r.repo = ? AND r.deleted = 0
				ORDER BY r.sort_sec DESC, r.sort_nsec DESC, r.sort_sub DESC, r.id DESC LIMIT 10`,
			index: "labeled_records_repo_sort",
			args:  []any{"did:plc:repo1"},
		},
		"repo_collection_sort": {
			sql: `SELECT r.id FROM labeled_records r
				WHERE r.repo = ? AND r.collection_id = ? AND r.deleted = 0
				ORDER BY r.sort_sec DESC, r.sort_nsec DESC, r.sort_sub DESC, r.id DESC LIMIT 10`,
			index: "labeled_records_repo_collection_sort",
			args:  []any{"did:plc:repo1", int64(1)},
		},
	} {
		rows, err := db2.readDB.QueryContext(ctx, "EXPLAIN QUERY PLAN "+q.sql, q.args...)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		rows.Close()
		joined := strings.Join(plan, " | ")
		if !strings.Contains(joined, q.index) || strings.Contains(joined, "USE TEMP B-TREE") || strings.Contains(joined, "SCAN ") {
			t.Fatalf("%s bad plan: %q", name, joined)
		}
	}
}

func TestUpgradeFromMigration11To12(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "upgrade12.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, rawDB, migrations)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 11); err != nil {
		rawDB.Close()
		t.Fatalf("migrate up to v11: %v", err)
	}

	// Seed v11 rows across relay events, origin events, account_label_state, and labeled_records.
	if _, err := rawDB.ExecContext(ctx, `
		INSERT INTO labeler_ids (id, did) VALUES (1, 'did:plc:lbl1');
		INSERT INTO label_events (
			id, sequence, upstream_sequence, batch_position, labeler_id,
			subject_uri, subject_cid, value, negated,
			created_sec, created_nsec, created_sub,
			expires_sec, expires_nsec, received_sec, received_nsec,
			signature, raw_cbor, via, canonical_hash
		) VALUES
			(1, 50, 1, 0, 1, 'did:plc:acct1', '', 'porn', 0, 1780000000, 500000000, '7', NULL, 0, 1780000001, 0, NULL, NULL, 0, X'0102030405060708090a0b0c0d0e0f10'),
			(2, NULL, 2, 0, 1, 'at://did:plc:repo1/app.bsky.feed.post/3kpost', 'bafycid1', 'porn', 0, 1780000010, 250000000, '', NULL, 0, 1780000011, 0, NULL, NULL, 1, X'1112131415161718191a1b1c1d1e1f20');
		UPDATE labeled_records SET cid = 'bafycid1', created_at = '2026-05-28T20:26:45.1234567891', sort_key = '2026-05-28T20:26:45.1234567891'
		WHERE uri = 'at://did:plc:repo1/app.bsky.feed.post/3kpost';
	`); err != nil {
		rawDB.Close()
		t.Fatalf("seed v11: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen through Store.Open so migration 12 runs end-to-end.
	upgraded := openTestStore(t, dbPath)

	accts, _, err := upgraded.ListLabeledAccounts(ctx, AccountQuery{LabelerDID: "did:plc:lbl1", Value: "porn", ActiveOnly: true, Limit: 10})
	if err != nil || len(accts) != 1 || accts[0].DID != "did:plc:acct1" || accts[0].LatestSub != "7" {
		t.Fatalf("upgraded accounts = %+v, %v", accts, err)
	}
	recs, _, err := upgraded.ListLabeledRecords(ctx, RecordQuery{DID: "did:plc:repo1", Collection: "app.bsky.feed.post", Limit: 10})
	if err != nil || len(recs) != 1 || recs[0].CID != "bafycid1" || recs[0].CreatedAt != "2026-05-28T20:26:45.1234567891Z" {
		t.Fatalf("upgraded records = %+v, %v", recs, err)
	}
	cols, err := upgraded.ListRepoCollections(ctx, "did:plc:repo1", false)
	if err != nil || len(cols) != 1 || cols[0].Collection != "app.bsky.feed.post" || cols[0].Count != 1 {
		t.Fatalf("upgraded collections = %+v, %v", cols, err)
	}
	targets, _, err := upgraded.ListActiveTargets(ctx, TargetQuery{LabelerDID: "did:plc:lbl1", Value: "porn", Limit: 10})
	if err != nil || len(targets) != 2 {
		t.Fatalf("upgraded targets = %+v, %v", targets, err)
	}
}

func TestApplyFramesMixedQuarantineAndRelayPriority(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "batch_quarantine.db")
	db, err := OpenWithOptions(ctx, dbPath, Options{
		StoreRawCBOR:       false,
		StoreSignatures:    false,
		StoreQuarantineRaw: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	base := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	if err := db.ApplyFrames(ctx, []Frame{
		{
			Sequence: 1, ReceivedAt: base,
			Events: []Event{{
				UpstreamSequence: 1, BatchPosition: 0, LabelerDID: "did:plc:lbl1",
				SubjectURI: "did:plc:acct1", Value: "spam", CreatedAt: base,
			}},
		},
		{
			Sequence: 2, ReceivedAt: base,
			Quarantine: &Quarantine{
				Sequence: 2, Reason: "LabelSrcMismatch", Raw: []byte("ignored"), ReceivedAt: base,
			},
			Gaps: []Gap{{FromSequence: 1, ToSequence: 2, Reason: "test", DetectedAt: base}},
		},
		{
			Sequence: 3, ReceivedAt: base,
			Quarantine: &Quarantine{
				Sequence: 3, Reason: "LabelSrcMismatch", Raw: []byte("ignored2"), ReceivedAt: base,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	st, err := db.State(ctx)
	if err != nil || st.Cursor != 3 || st.QuarantineCount != 2 || st.GapCount != 1 {
		t.Fatalf("unexpected state after mixed batch: %+v, %v", st, err)
	}
	qframes, err := db.ListQuarantinedFrames(ctx)
	if err != nil || len(qframes) != 2 || len(qframes[0].Raw) != 0 || len(qframes[1].Raw) != 0 {
		t.Fatalf("unexpected quarantined frames: %+v, %v", qframes, err)
	}

	// Verify strict relay writer priority: while one background transaction holds
	// the writer slot and another background writer waits, a relay writer must
	// acquire the slot ahead of the waiting background writer.
	bgTx, bgDone, err := db.beginBackgroundWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	order := make(chan string, 2)
	bgWaiting := make(chan struct{})
	go func() {
		close(bgWaiting)
		tx, done, err := db.beginBackgroundWrite(ctx)
		if err != nil {
			t.Errorf("waiting bg write: %v", err)
			return
		}
		order <- "bg"
		tx.Rollback()
		done()
	}()
	<-bgWaiting
	time.Sleep(15 * time.Millisecond)

	relayDoneCh := make(chan struct{})
	go func() {
		defer close(relayDoneCh)
		tx, done, err := db.beginRelayWrite(ctx)
		if err != nil {
			t.Errorf("relay write: %v", err)
			return
		}
		order <- "relay"
		tx.Rollback()
		done()
	}()
	// Wait until relayWriters > 0 is registered before releasing bgTx.
	for {
		db.writeGateMu.Lock()
		waiting := db.relayWriters
		db.writeGateMu.Unlock()
		if waiting > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	bgTx.Rollback()
	bgDone()
	<-relayDoneCh

	first := <-order
	second := <-order
	if first != "relay" || second != "bg" {
		t.Fatalf("writer acquisition order = [%s, %s], want [relay, bg]", first, second)
	}
}

func TestApplyOriginGapFramesPreservesCursor(t *testing.T) {
	ctx := context.Background()
	db := openTestStore(t, filepath.Join(t.TempDir(), "gap.db"))

	base := time.Date(2026, 12, 2, 5, 44, 0, 0, time.UTC)
	if err := db.UpsertOrigins(ctx, []Origin{{DID: "did:plc:lbl1", Endpoint: "https://lbl.example"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.ApplyOriginFrames(ctx, []OriginFrame{{
		DID: "did:plc:lbl1", Seq: 5, ReceivedAt: base,
		Events: []Event{{
			UpstreamSequence: 5, BatchPosition: 0, LabelerDID: "did:plc:lbl1",
			SubjectURI: "did:plc:acct0", Value: "spam", CreatedAt: base,
		}},
	}}); err != nil {
		t.Fatal(err)
	}

	// Repair a far-ahead upstream gap at seq 47118935.
	gapFrame := OriginFrame{
		DID: "did:plc:lbl1", Seq: 47118935, ReceivedAt: base,
		Events: []Event{{
			UpstreamSequence: 47118935, BatchPosition: 0, LabelerDID: "did:plc:lbl1",
			SubjectURI: "did:plc:acct1", Value: "!takedown", CreatedAt: base,
		}},
	}
	applied, duplicated, err := db.ApplyOriginGapFrames(ctx, []OriginFrame{gapFrame})
	if err != nil || applied != 1 || duplicated != 0 {
		t.Fatalf("first ApplyOriginGapFrames = (%d, %d, %v), want (1, 0, nil)", applied, duplicated, err)
	}
	// Re-applying is idempotent and counted as duplicate.
	applied, duplicated, err = db.ApplyOriginGapFrames(ctx, []OriginFrame{gapFrame})
	if err != nil || applied != 0 || duplicated != 1 {
		t.Fatalf("second ApplyOriginGapFrames = (%d, %d, %v), want (0, 1, nil)", applied, duplicated, err)
	}

	// Sequential backfill cursor, earliest_seq, and latest_seq must stay at 5.
	origin, found, err := db.GetOrigin(ctx, "did:plc:lbl1")
	if err != nil || !found {
		t.Fatalf("GetOrigin = (%+v, %v, %v)", origin, found, err)
	}
	if origin.Cursor != 5 || origin.EarliestSeq == nil || *origin.EarliestSeq != 5 ||
		origin.LatestSeq == nil || *origin.LatestSeq != 5 {
		t.Fatalf("gap repair mutated backfill cursor/range: %+v", origin)
	}
	if origin.LabelsApplied != 2 || origin.LabelsDuplicated != 1 {
		t.Fatalf("unexpected origin counters: applied=%d duplicated=%d", origin.LabelsApplied, origin.LabelsDuplicated)
	}

	page, err := db.ListEvents(ctx, EventQuery{Subject: "did:plc:acct1", Limit: 10})
	if err != nil || len(page.Events) != 1 || page.Events[0].Value != "!takedown" || page.Events[0].UpstreamSequence != 47118935 {
		t.Fatalf("recovered event not queryable: %+v, %v", page.Events, err)
	}
}
