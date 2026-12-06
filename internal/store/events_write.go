package store

import (
	"context"
	"database/sql"
	"fmt"
	"math"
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
	value     string
}

type labelerValueAgg struct {
	applied    int64
	negated    int64
	firstSec   int64
	firstNsec  int64
	latestSec  int64
	latestNsec int64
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
				subject_uri, subject_cid, value, negated,
				created_sec, created_nsec, created_sub,
				expires_sec, expires_nsec,
				received_sec, received_nsec,
				signature, raw_cbor, via, canonical_hash)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
	var expiresSec any
	var expiresNsec int64
	if event.ExpiresAt != nil {
		expUTC := event.ExpiresAt.UTC()
		expiresAt = encodeTime(expUTC)
		expiresSec = expUTC.Unix()
		expiresNsec = int64(expUTC.Nanosecond())
	}
	createdUTC := event.CreatedAt.UTC()
	createdSec := createdUTC.Unix()
	createdNsec := int64(createdUTC.Nanosecond())
	createdAt := encodeTime(createdUTC)
	createdSub := extractSubNano(event.CreatedKey)

	var receivedSec, receivedNsec int64
	if !receivedAt.IsZero() {
		recUTC := receivedAt.UTC()
		receivedSec = recUTC.Unix()
		receivedNsec = int64(recUTC.Nanosecond())
	}
	labelerID, err := w.s.ensureLabelerID(ctx, w.tx, event.LabelerDID, w.pendingLabelers)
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
		event.SubjectURI, event.SubjectCID, event.Value, event.Negated,
		createdSec, createdNsec, createdSub,
		expiresSec, expiresNsec,
		receivedSec, receivedNsec,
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

	w.recordValueDelta(labelerID, event.Value, event.Negated, createdSec, createdNsec)

	if acctDID, isProfile, ok := parseAccountTarget(event.SubjectURI); ok {
		if err := w.upsertAccountState(ctx, labelerID, event.Value, acctDID, isProfile,
			createdSec, createdNsec, createdSub,
			event.UpstreamSequence, batchPos, eventID,
			event.Negated, expiresSec, expiresNsec); err != nil {
			return false, err
		}
	}
	if repo, collection, _, ok := ParseRecordURI(event.SubjectURI); ok {
		if err := w.upsertLabeledRecord(ctx, event.SubjectURI, repo, collection,
			createdSec, createdNsec, createdSub); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (w *eventWriter) recordValueDelta(labelerID int64, value string, negated bool, createdSec, createdNsec int64) {
	key := labelerValueKey{labelerID: labelerID, value: value}
	agg := w.valueDeltas[key]
	if agg == nil {
		agg = &labelerValueAgg{
			firstSec:   createdSec,
			firstNsec:  createdNsec,
			latestSec:  createdSec,
			latestNsec: createdNsec,
		}
		w.valueDeltas[key] = agg
	} else {
		if createdSec < agg.firstSec || (createdSec == agg.firstSec && createdNsec < agg.firstNsec) {
			agg.firstSec = createdSec
			agg.firstNsec = createdNsec
		}
		if createdSec > agg.latestSec || (createdSec == agg.latestSec && createdNsec > agg.latestNsec) {
			agg.latestSec = createdSec
			agg.latestNsec = createdNsec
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
	labelerID int64,
	value, accountDID string,
	isProfile bool,
	createdSec, createdNsec int64,
	createdSub string,
	upstreamSeq int64,
	batchPos int,
	eventID int64,
	negated bool,
	expiresSec any,
	expiresNsec int64,
) error {
	valueID, err := w.s.ensureValueID(ctx, w.tx, value, w.pendingValues)
	if err != nil {
		return err
	}
	var untilSec any
	var untilNsec int64
	if !negated {
		if expiresSec == nil {
			untilSec = int64(math.MaxInt64)
		} else {
			untilSec = expiresSec
			untilNsec = expiresNsec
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
		_, err = w.upsertDIDStateStmt.ExecContext(ctx,
			labelerID, valueID, accountDID,
			createdSec, createdNsec, createdSub, upstreamSeq, batchPos, eventID, untilSec, untilNsec,
			createdSec, createdNsec, createdSub, untilSec, untilNsec)
		return err
	}

	if w.upsertProfileStateStmt == nil {
		stmt, err := w.tx.PrepareContext(ctx, upsertProfileAccountStateSQL)
		if err != nil {
			return fmt.Errorf("prepare profile account state upsert: %w", err)
		}
		w.upsertProfileStateStmt = stmt
	}
	_, err = w.upsertProfileStateStmt.ExecContext(ctx,
		labelerID, valueID, accountDID,
		createdSec, createdNsec, createdSub, upstreamSeq, batchPos, eventID, untilSec, untilNsec,
		createdSec, createdNsec, createdSub, untilSec, untilNsec)
	return err
}

func (w *eventWriter) upsertLabeledRecord(
	ctx context.Context,
	uri, repo, collection string,
	createdSec, createdNsec int64,
	createdSub string,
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
	_, err = w.upsertRecordStmt.ExecContext(ctx,
		uri, collectionID,
		createdSec, createdNsec, createdSub,
		createdSec, createdNsec, createdSub,
		nextLookup)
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
			key.labelerID, key.value, agg.applied, agg.negated,
			agg.firstSec, agg.firstNsec, agg.latestSec, agg.latestNsec); err != nil {
			return fmt.Errorf("upsert labeler value %q: %w", key.value, err)
		}
	}
	clear(w.valueDeltas)
	return nil
}

const upsertDIDAccountStateSQL = `
INSERT INTO account_label_state (
	labeler_id, value_id, account_did,
	did_sec, did_nsec, did_sub, did_upstream_seq, did_batch_pos, did_event_id,
	did_until_sec, did_until_nsec,
	latest_sec, latest_nsec, latest_sub,
	active_until_sec, active_until_nsec
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (labeler_id, value_id, account_did) DO UPDATE SET
	did_sec = excluded.did_sec,
	did_nsec = excluded.did_nsec,
	did_sub = excluded.did_sub,
	did_upstream_seq = excluded.did_upstream_seq,
	did_batch_pos = excluded.did_batch_pos,
	did_event_id = excluded.did_event_id,
	did_until_sec = excluded.did_until_sec,
	did_until_nsec = excluded.did_until_nsec,
	latest_sec = CASE
		WHEN account_label_state.profile_event_id = 0
		  OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
		  >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
		THEN excluded.did_sec
		ELSE account_label_state.profile_sec
	END,
	latest_nsec = CASE
		WHEN account_label_state.profile_event_id = 0
		  OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
		  >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
		THEN excluded.did_nsec
		ELSE account_label_state.profile_nsec
	END,
	latest_sub = CASE
		WHEN account_label_state.profile_event_id = 0
		  OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
		  >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
		THEN excluded.did_sub
		ELSE account_label_state.profile_sub
	END,
	active_until_sec = CASE
		WHEN excluded.did_until_sec IS NULL THEN account_label_state.profile_until_sec
		WHEN account_label_state.profile_until_sec IS NULL THEN excluded.did_until_sec
		WHEN (excluded.did_until_sec, excluded.did_until_nsec)
		  >= (account_label_state.profile_until_sec, account_label_state.profile_until_nsec)
		THEN excluded.did_until_sec
		ELSE account_label_state.profile_until_sec
	END,
	active_until_nsec = CASE
		WHEN excluded.did_until_sec IS NULL THEN account_label_state.profile_until_nsec
		WHEN account_label_state.profile_until_sec IS NULL THEN excluded.did_until_nsec
		WHEN (excluded.did_until_sec, excluded.did_until_nsec)
		  >= (account_label_state.profile_until_sec, account_label_state.profile_until_nsec)
		THEN excluded.did_until_nsec
		ELSE account_label_state.profile_until_nsec
	END
WHERE account_label_state.did_event_id = 0
   OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub, excluded.did_upstream_seq, excluded.did_batch_pos, excluded.did_event_id)
    > (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub, account_label_state.did_upstream_seq, account_label_state.did_batch_pos, account_label_state.did_event_id)`

const upsertProfileAccountStateSQL = `
INSERT INTO account_label_state (
	labeler_id, value_id, account_did,
	profile_sec, profile_nsec, profile_sub, profile_upstream_seq, profile_batch_pos, profile_event_id,
	profile_until_sec, profile_until_nsec,
	latest_sec, latest_nsec, latest_sub,
	active_until_sec, active_until_nsec
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (labeler_id, value_id, account_did) DO UPDATE SET
	profile_sec = excluded.profile_sec,
	profile_nsec = excluded.profile_nsec,
	profile_sub = excluded.profile_sub,
	profile_upstream_seq = excluded.profile_upstream_seq,
	profile_batch_pos = excluded.profile_batch_pos,
	profile_event_id = excluded.profile_event_id,
	profile_until_sec = excluded.profile_until_sec,
	profile_until_nsec = excluded.profile_until_nsec,
	latest_sec = CASE
		WHEN account_label_state.did_event_id = 0
		  OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
		  >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
		THEN excluded.profile_sec
		ELSE account_label_state.did_sec
	END,
	latest_nsec = CASE
		WHEN account_label_state.did_event_id = 0
		  OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
		  >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
		THEN excluded.profile_nsec
		ELSE account_label_state.did_nsec
	END,
	latest_sub = CASE
		WHEN account_label_state.did_event_id = 0
		  OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
		  >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
		THEN excluded.profile_sub
		ELSE account_label_state.did_sub
	END,
	active_until_sec = CASE
		WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_sec
		WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_sec
		WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
		  >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
		THEN excluded.profile_until_sec
		ELSE account_label_state.did_until_sec
	END,
	active_until_nsec = CASE
		WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_nsec
		WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_nsec
		WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
		  >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
		THEN excluded.profile_until_nsec
		ELSE account_label_state.did_until_nsec
	END
WHERE account_label_state.profile_event_id = 0
   OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub, excluded.profile_upstream_seq, excluded.profile_batch_pos, excluded.profile_event_id)
    > (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub, account_label_state.profile_upstream_seq, account_label_state.profile_batch_pos, account_label_state.profile_event_id)`

const upsertLabeledRecordSQL = `
INSERT INTO labeled_records (
	uri, collection_id,
	latest_sec, latest_nsec, latest_sub,
	sort_sec, sort_nsec, sort_sub,
	next_lookup
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (uri) DO UPDATE SET
	latest_sec = CASE
		WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
		   > (labeled_records.latest_sec, labeled_records.latest_nsec, labeled_records.latest_sub)
		THEN excluded.latest_sec
		ELSE labeled_records.latest_sec
	END,
	latest_nsec = CASE
		WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
		   > (labeled_records.latest_sec, labeled_records.latest_nsec, labeled_records.latest_sub)
		THEN excluded.latest_nsec
		ELSE labeled_records.latest_nsec
	END,
	latest_sub = CASE
		WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
		   > (labeled_records.latest_sec, labeled_records.latest_nsec, labeled_records.latest_sub)
		THEN excluded.latest_sub
		ELSE labeled_records.latest_sub
	END,
	sort_sec = CASE
		WHEN labeled_records.created_sec IS NOT NULL THEN labeled_records.created_sec
		WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
		   > (labeled_records.sort_sec, labeled_records.sort_nsec, labeled_records.sort_sub)
		THEN excluded.latest_sec
		ELSE labeled_records.sort_sec
	END,
	sort_nsec = CASE
		WHEN labeled_records.created_sec IS NOT NULL THEN labeled_records.created_nsec
		WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
		   > (labeled_records.sort_sec, labeled_records.sort_nsec, labeled_records.sort_sub)
		THEN excluded.latest_nsec
		ELSE labeled_records.sort_nsec
	END,
	sort_sub = CASE
		WHEN labeled_records.created_sec IS NOT NULL THEN labeled_records.created_sub
		WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
		   > (labeled_records.sort_sec, labeled_records.sort_nsec, labeled_records.sort_sub)
		THEN excluded.latest_sub
		ELSE labeled_records.sort_sub
	END`

const upsertLabelerValueSQL = `
INSERT INTO labeler_values (
	labeler_id, value, applied_count, negated_count,
	first_sec, first_nsec, latest_sec, latest_nsec
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (labeler_id, value) DO UPDATE SET
	applied_count = labeler_values.applied_count + excluded.applied_count,
	negated_count = labeler_values.negated_count + excluded.negated_count,
	first_sec = CASE
		WHEN (excluded.first_sec, excluded.first_nsec) < (labeler_values.first_sec, labeler_values.first_nsec)
		THEN excluded.first_sec
		ELSE labeler_values.first_sec
	END,
	first_nsec = CASE
		WHEN (excluded.first_sec, excluded.first_nsec) < (labeler_values.first_sec, labeler_values.first_nsec)
		THEN excluded.first_nsec
		ELSE labeler_values.first_nsec
	END,
	latest_sec = CASE
		WHEN (excluded.latest_sec, excluded.latest_nsec) > (labeler_values.latest_sec, labeler_values.latest_nsec)
		THEN excluded.latest_sec
		ELSE labeler_values.latest_sec
	END,
	latest_nsec = CASE
		WHEN (excluded.latest_sec, excluded.latest_nsec) > (labeler_values.latest_sec, labeler_values.latest_nsec)
		THEN excluded.latest_nsec
		ELSE labeler_values.latest_nsec
	END`
