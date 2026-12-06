package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// parseAccountTarget returns the owning account DID and whether uri targets
// the account's app.bsky.actor.profile/self record rather than the bare DID.
func parseAccountTarget(uri string) (did string, isProfile bool, ok bool) {
	if strings.HasPrefix(uri, "did:") && !strings.Contains(uri, "/") {
		parts := strings.SplitN(uri, ":", 3)
		if len(parts) == 3 && parts[1] != "" && parts[2] != "" {
			return uri, false, true
		}
		return "", false, false
	}
	const prefix = "at://"
	const suffix = "/app.bsky.actor.profile/self"
	if strings.HasPrefix(uri, prefix) && strings.HasSuffix(uri, suffix) {
		mid := uri[len(prefix) : len(uri)-len(suffix)]
		if strings.HasPrefix(mid, "did:") && !strings.Contains(mid, "/") {
			parts := strings.SplitN(mid, ":", 3)
			if len(parts) == 3 && parts[1] != "" && parts[2] != "" {
				return mid, true, true
			}
		}
	}
	return "", false, false
}

type labelerValueKey struct {
	labelerID int64
	valueID   int64
}

type labelerValueAgg struct {
	applied  int64
	negated  int64
	firstUS  int64
	latestUS int64
}

// eventWriter inserts label events and maintains all derived projections
// (account_label_state, labeled_records, labeler_values) within a single
// SQLite transaction using in-memory ID caches and per-batch value aggregation.
type eventWriter struct {
	s       *Store
	tx      *sql.Tx
	nowUnix int64

	insertEventStmt        *sql.Stmt
	upsertDIDStateStmt     *sql.Stmt
	upsertProfileStateStmt *sql.Stmt
	upsertRecordStmt       *sql.Stmt
	upsertValueStmt        *sql.Stmt

	pendingLabelers    map[string]int64
	pendingValues      map[string]int64
	pendingCollections map[string]int64
	valueDeltas        map[labelerValueKey]*labelerValueAgg
}

func (s *Store) newEventWriter(tx *sql.Tx) *eventWriter {
	return &eventWriter{
		s:                  s,
		tx:                 tx,
		nowUnix:            time.Now().UTC().Unix(),
		pendingLabelers:    make(map[string]int64),
		pendingValues:      make(map[string]int64),
		pendingCollections: make(map[string]int64),
		valueDeltas:        make(map[labelerValueKey]*labelerValueAgg),
	}
}

func (w *eventWriter) close() {
	for _, stmt := range []*sql.Stmt{
		w.insertEventStmt,
		w.upsertDIDStateStmt,
		w.upsertProfileStateStmt,
		w.upsertRecordStmt,
		w.upsertValueStmt,
	} {
		if stmt != nil {
			stmt.Close()
		}
	}
}

func (w *eventWriter) commitCaches() {
	w.s.cacheLabelerIDs(w.pendingLabelers)
	w.s.cacheValueIDs(w.pendingValues)
	w.s.cacheCollectionIDs(w.pendingCollections)
}

func (w *eventWriter) insert(
	ctx context.Context,
	seq any,
	batchPos int,
	via int,
	event Event,
	fallbackReceivedAt time.Time,
) (bool, error) {
	if w.insertEventStmt == nil {
		stmt, err := w.tx.PrepareContext(ctx, `
			INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_id,
				subject_uri, subject_cid, value_id, negated,
				created_us, expires_us, received_us,
				signature, raw_cbor, via, canonical_hash)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT DO NOTHING`)
		if err != nil {
			return false, fmt.Errorf("prepare label event insert: %w", err)
		}
		w.insertEventStmt = stmt
	}

	receivedAt := event.ReceivedAt
	if receivedAt.IsZero() {
		receivedAt = fallbackReceivedAt
	}
	var expiresAt string
	var expiresUS any
	if event.ExpiresAt != nil {
		expUTC := event.ExpiresAt.UTC()
		expiresAt = encodeTime(expUTC)
		expiresUS = timeToMicros(expUTC)
	}
	createdUTC := event.CreatedAt.UTC()
	createdUS := timeToMicros(createdUTC)
	createdAt := encodeTime(createdUTC)
	receivedUS := timeToMicros(receivedAt)

	labelerID, err := w.s.ensureLabelerID(ctx, w.tx, event.LabelerDID, w.pendingLabelers)
	if err != nil {
		return false, err
	}
	valueID, err := w.s.ensureValueID(ctx, w.tx, event.Value, w.pendingValues)
	if err != nil {
		return false, err
	}
	var signature []byte
	if w.s.storeSignatures {
		signature = event.Signature
	}
	var rawCBOR []byte
	if w.s.storeRawCBOR {
		rawCBOR = event.RawCBOR
	}
	hash := canonicalHash(event.LabelerDID, event.SubjectURI, event.SubjectCID,
		event.Value, event.Negated, createdAt, expiresAt)

	res, err := w.insertEventStmt.ExecContext(ctx,
		seq, event.UpstreamSequence, batchPos, labelerID,
		event.SubjectURI, event.SubjectCID, valueID, event.Negated,
		createdUS, expiresUS, receivedUS,
		signature, rawCBOR, via, hash)
	if err != nil {
		return false, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if rows == 0 {
		return false, nil
	}
	eventID, err := res.LastInsertId()
	if err != nil {
		return false, err
	}

	w.recordValueDelta(labelerID, valueID, event.Negated, createdUS)

	if acctDID, isProfile, ok := parseAccountTarget(event.SubjectURI); ok {
		if err := w.upsertAccountState(ctx, labelerID, valueID, acctDID, isProfile,
			createdUS, event.UpstreamSequence, batchPos, eventID,
			event.Negated, expiresUS); err != nil {
			return false, err
		}
	}
	if repo, collection, _, ok := ParseRecordURI(event.SubjectURI); ok {
		if err := w.upsertLabeledRecord(ctx, event.SubjectURI, repo, collection, createdUS); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (w *eventWriter) recordValueDelta(labelerID, valueID int64, negated bool, createdUS int64) {
	key := labelerValueKey{labelerID: labelerID, valueID: valueID}
	agg := w.valueDeltas[key]
	if agg == nil {
		agg = &labelerValueAgg{firstUS: createdUS, latestUS: createdUS}
		w.valueDeltas[key] = agg
	} else {
		if createdUS < agg.firstUS {
			agg.firstUS = createdUS
		}
		if createdUS > agg.latestUS {
			agg.latestUS = createdUS
		}
	}
	if negated {
		agg.negated++
	} else {
		agg.applied++
	}
}

func (w *eventWriter) upsertAccountState(
	ctx context.Context,
	labelerID, valueID int64,
	accountDID string,
	isProfile bool,
	createdUS, upstreamSeq int64,
	batchPos int,
	eventID int64,
	negated bool,
	expiresUS any,
) error {
	var untilUS any
	if !negated {
		if expiresUS == nil {
			untilUS = permanentUntilUS
		} else {
			untilUS = expiresUS
		}
	}

	if !isProfile {
		if w.upsertDIDStateStmt == nil {
			stmt, err := w.tx.PrepareContext(ctx, upsertDIDAccountStateSQL)
			if err != nil {
				return fmt.Errorf("prepare DID account state upsert: %w", err)
			}
			w.upsertDIDStateStmt = stmt
		}
		_, err := w.upsertDIDStateStmt.ExecContext(ctx,
			labelerID, valueID, accountDID,
			createdUS, upstreamSeq, batchPos, eventID, untilUS,
			createdUS, untilUS)
		return err
	}

	if w.upsertProfileStateStmt == nil {
		stmt, err := w.tx.PrepareContext(ctx, upsertProfileAccountStateSQL)
		if err != nil {
			return fmt.Errorf("prepare profile account state upsert: %w", err)
		}
		w.upsertProfileStateStmt = stmt
	}
	_, err := w.upsertProfileStateStmt.ExecContext(ctx,
		labelerID, valueID, accountDID,
		createdUS, upstreamSeq, batchPos, eventID, untilUS,
		createdUS, untilUS)
	return err
}

func (w *eventWriter) upsertLabeledRecord(
	ctx context.Context,
	uri, repo, collection string,
	createdUS int64,
) error {
	collectionID, err := w.s.ensureCollectionID(ctx, w.tx, collection, w.pendingCollections)
	if err != nil {
		return err
	}
	if w.upsertRecordStmt == nil {
		stmt, err := w.tx.PrepareContext(ctx, upsertLabeledRecordSQL)
		if err != nil {
			return fmt.Errorf("prepare labeled record upsert: %w", err)
		}
		w.upsertRecordStmt = stmt
	}
	nextLookup := w.nowUnix
	if w.s.isDeactivated(repo) {
		nextLookup = parkedLookup
	}
	_, err = w.upsertRecordStmt.ExecContext(ctx, uri, collectionID, createdUS, createdUS, nextLookup)
	return err
}

func (w *eventWriter) flush(ctx context.Context) error {
	if len(w.valueDeltas) == 0 {
		return nil
	}
	if w.upsertValueStmt == nil {
		stmt, err := w.tx.PrepareContext(ctx, upsertLabelerValueSQL)
		if err != nil {
			return fmt.Errorf("prepare labeler value upsert: %w", err)
		}
		w.upsertValueStmt = stmt
	}
	for key, agg := range w.valueDeltas {
		if _, err := w.upsertValueStmt.ExecContext(ctx,
			key.labelerID, key.valueID, agg.applied, agg.negated, agg.firstUS, agg.latestUS); err != nil {
			return fmt.Errorf("upsert labeler value %d: %w", key.valueID, err)
		}
	}
	clear(w.valueDeltas)
	return nil
}

const upsertDIDAccountStateSQL = `
INSERT INTO account_label_state (
	labeler_id, value_id, account_did,
	did_us, did_upstream_seq, did_batch_pos, did_event_id, did_until_us,
	latest_us, active_until_us
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (labeler_id, value_id, account_did) DO UPDATE SET
	did_us = excluded.did_us,
	did_upstream_seq = excluded.did_upstream_seq,
	did_batch_pos = excluded.did_batch_pos,
	did_event_id = excluded.did_event_id,
	did_until_us = excluded.did_until_us,
	latest_us = CASE
		WHEN account_label_state.profile_event_id = 0 OR excluded.did_us >= account_label_state.profile_us
		THEN excluded.did_us
		ELSE account_label_state.profile_us
	END,
	active_until_us = CASE
		WHEN excluded.did_until_us IS NULL THEN account_label_state.profile_until_us
		WHEN account_label_state.profile_until_us IS NULL THEN excluded.did_until_us
		ELSE max(excluded.did_until_us, account_label_state.profile_until_us)
	END
WHERE account_label_state.did_event_id = 0
   OR (excluded.did_us, excluded.did_upstream_seq, excluded.did_batch_pos, excluded.did_event_id)
    > (account_label_state.did_us, account_label_state.did_upstream_seq, account_label_state.did_batch_pos, account_label_state.did_event_id)`

const upsertProfileAccountStateSQL = `
INSERT INTO account_label_state (
	labeler_id, value_id, account_did,
	profile_us, profile_upstream_seq, profile_batch_pos, profile_event_id, profile_until_us,
	latest_us, active_until_us
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (labeler_id, value_id, account_did) DO UPDATE SET
	profile_us = excluded.profile_us,
	profile_upstream_seq = excluded.profile_upstream_seq,
	profile_batch_pos = excluded.profile_batch_pos,
	profile_event_id = excluded.profile_event_id,
	profile_until_us = excluded.profile_until_us,
	latest_us = CASE
		WHEN account_label_state.did_event_id = 0 OR excluded.profile_us >= account_label_state.did_us
		THEN excluded.profile_us
		ELSE account_label_state.did_us
	END,
	active_until_us = CASE
		WHEN excluded.profile_until_us IS NULL THEN account_label_state.did_until_us
		WHEN account_label_state.did_until_us IS NULL THEN excluded.profile_until_us
		ELSE max(excluded.profile_until_us, account_label_state.did_until_us)
	END
WHERE account_label_state.profile_event_id = 0
   OR (excluded.profile_us, excluded.profile_upstream_seq, excluded.profile_batch_pos, excluded.profile_event_id)
    > (account_label_state.profile_us, account_label_state.profile_upstream_seq, account_label_state.profile_batch_pos, account_label_state.profile_event_id)`

const upsertLabeledRecordSQL = `
INSERT INTO labeled_records (uri, collection_id, latest_us, sort_us, next_lookup)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (uri) DO UPDATE SET
	latest_us = max(labeled_records.latest_us, excluded.latest_us),
	sort_us = coalesce(labeled_records.created_us, max(labeled_records.sort_us, excluded.latest_us))`

const upsertLabelerValueSQL = `
INSERT INTO labeler_values (labeler_id, value_id, applied_count, negated_count, first_us, latest_us)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (labeler_id, value_id) DO UPDATE SET
	applied_count = labeler_values.applied_count + excluded.applied_count,
	negated_count = labeler_values.negated_count + excluded.negated_count,
	first_us = min(labeler_values.first_us, excluded.first_us),
	latest_us = max(labeler_values.latest_us, excluded.latest_us)`
