package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// UpsertOrigins records discovered backfill origins. New rows keep their
// discovery provenance; existing rows only refresh the registry's endpoint
// hint unless a verified DID-document endpoint has been resolved for them.
func (s *Store) UpsertOrigins(ctx context.Context, origins []Origin) error {
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()
	now := encodeTime(time.Now())
	for _, origin := range origins {
		if origin.DID == "" {
			return errors.New("origin DID is required")
		}
		endpointSource := ""
		if origin.Endpoint != "" {
			endpointSource = "registry"
		}
		_, err := tx.ExecContext(ctx, `
			INSERT INTO origins (did, endpoint, endpoint_source, discovered_at, discovery_source, updated_at)
			VALUES (?, ?, ?, ?, 'registry', ?)
			ON CONFLICT (did) DO UPDATE SET
				endpoint = excluded.endpoint,
				endpoint_source = excluded.endpoint_source,
				updated_at = excluded.updated_at
			WHERE origins.endpoint_source = '' OR origins.endpoint_source = 'registry'`,
			origin.DID, origin.Endpoint, endpointSource, now, now)
		if err != nil {
			return fmt.Errorf("upsert origin %q: %w", origin.DID, err)
		}
	}
	return tx.Commit()
}

// UpsertDeclaredOrigins records backfill origins discovered from service
// declaration events. Existing rows keep whatever the registry reported.
func (s *Store) UpsertDeclaredOrigins(ctx context.Context, dids []string) error {
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()
	now := encodeTime(time.Now())
	for _, did := range dids {
		if did == "" {
			return errors.New("origin DID is required")
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO origins (did, discovered_at, discovery_source, updated_at)
			VALUES (?, ?, 'declaration', ?)
			ON CONFLICT (did) DO NOTHING`,
			did, now, now); err != nil {
			return fmt.Errorf("upsert declared origin %q: %w", did, err)
		}
	}
	return tx.Commit()
}

// ApplyOriginFrame atomically claims the origin's sequence, applies the
// message's labels (deduplicating against labels already delivered by the
// relay or an earlier replay), and updates coverage counters. A message whose
// sequence is not ahead of the durable cursor is a replay and is skipped.
func (s *Store) ApplyOriginFrame(ctx context.Context, frame OriginFrame) (applied int64, duplicated int64, err error) {
	return s.ApplyOriginFrames(ctx, []OriginFrame{frame})
}

// ApplyOriginFrames atomically applies a batch of frames from a single origin
// in one SQLite transaction, advancing the cursor and coverage counters once.
func (s *Store) ApplyOriginFrames(ctx context.Context, frames []OriginFrame) (applied int64, duplicated int64, err error) {
	if len(frames) == 0 {
		return 0, 0, nil
	}
	did := frames[0].DID
	for _, frame := range frames {
		if frame.DID == "" {
			return 0, 0, errors.New("origin DID is required")
		}
		if frame.DID != did {
			return 0, 0, fmt.Errorf("origin batch mixes DIDs %q and %q", did, frame.DID)
		}
		if frame.Seq <= 0 {
			return 0, 0, errors.New("origin sequence must be positive")
		}
		if frame.RejectedReason == "" && len(frame.Events) == 0 {
			return 0, 0, errors.New("origin frame carries no labels")
		}
	}

	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer done()
	defer tx.Rollback()

	var cursor int64
	if err := tx.QueryRowContext(ctx, "SELECT cursor FROM origins WHERE did = ?", did).Scan(&cursor); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, 0, fmt.Errorf("unknown origin %q", did)
		}
		return 0, 0, err
	}

	insertStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_id,
			subject_uri, subject_cid, value, negated,
			created_sec, created_nsec, created_sub,
			expires_sec, expires_nsec,
			received_sec, received_nsec,
			signature, raw_cbor, via, canonical_hash)
		VALUES (NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING`)
	if err != nil {
		return 0, 0, fmt.Errorf("prepare origin label insert: %w", err)
	}
	defer insertStmt.Close()

	pendingLabelers := make(map[string]int64)
	var earliestSeq, latestSeq, rejected int64
	var lastEventAt, lastError string
	advanced := false

	for _, frame := range frames {
		if frame.Seq <= cursor {
			continue
		}
		if !advanced {
			earliestSeq = frame.Seq
			advanced = true
		}
		cursor = frame.Seq
		latestSeq = frame.Seq
		receivedAt := encodeTime(frame.ReceivedAt)
		lastEventAt = receivedAt
		lastError = frame.RejectedReason
		rejected += rejectedCount(frame)
		if frame.RejectedReason != "" {
			continue
		}

		frameApplied, frameDuplicated, err := s.insertOriginFrameEvents(ctx, tx, insertStmt, pendingLabelers, frame)
		if err != nil {
			return 0, 0, err
		}
		applied += frameApplied
		duplicated += frameDuplicated
	}

	if !advanced {
		return 0, 0, nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE origins SET
			cursor = ?,
			earliest_seq = coalesce(earliest_seq, ?),
			latest_seq = max(coalesce(latest_seq, 0), ?),
			labels_applied = labels_applied + ?,
			labels_duplicated = labels_duplicated + ?,
			rejected_messages = rejected_messages + ?,
			last_event_at = ?,
			last_error = ?,
			updated_at = ?
		WHERE did = ?`,
		cursor, earliestSeq, latestSeq, applied, duplicated, rejected,
		lastEventAt, lastError, lastEventAt, did); err != nil {
		return 0, 0, fmt.Errorf("update origin coverage: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	s.cacheLabelerIDs(pendingLabelers)
	return applied, duplicated, nil
}

// ApplyOriginGapFrames inserts label events recovered directly from a labeler
// to fill an upstream sequence gap observed on the relay stream. Unlike
// ApplyOriginFrames, it never moves origins.cursor, earliest_seq, latest_seq,
// or status so historical sequential backfill remains intact.
func (s *Store) ApplyOriginGapFrames(ctx context.Context, frames []OriginFrame) (applied int64, duplicated int64, err error) {
	if len(frames) == 0 {
		return 0, 0, nil
	}
	did := frames[0].DID
	for _, frame := range frames {
		if frame.DID == "" {
			return 0, 0, errors.New("origin DID is required")
		}
		if frame.DID != did {
			return 0, 0, fmt.Errorf("origin gap batch mixes DIDs %q and %q", did, frame.DID)
		}
		if frame.Seq <= 0 {
			return 0, 0, errors.New("origin sequence must be positive")
		}
	}

	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer done()
	defer tx.Rollback()

	insertStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_id,
			subject_uri, subject_cid, value, negated,
			created_sec, created_nsec, created_sub,
			expires_sec, expires_nsec,
			received_sec, received_nsec,
			signature, raw_cbor, via, canonical_hash)
		VALUES (NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING`)
	if err != nil {
		return 0, 0, fmt.Errorf("prepare origin gap label insert: %w", err)
	}
	defer insertStmt.Close()

	pendingLabelers := make(map[string]int64)
	for _, frame := range frames {
		if frame.RejectedReason != "" || len(frame.Events) == 0 {
			continue
		}
		frameApplied, frameDuplicated, err := s.insertOriginFrameEvents(ctx, tx, insertStmt, pendingLabelers, frame)
		if err != nil {
			return 0, 0, err
		}
		applied += frameApplied
		duplicated += frameDuplicated
	}
	if applied > 0 || duplicated > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE origins SET
				labels_applied = labels_applied + ?,
				labels_duplicated = labels_duplicated + ?
			WHERE did = ?`,
			applied, duplicated, did); err != nil {
			return 0, 0, fmt.Errorf("update origin gap coverage: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	s.cacheLabelerIDs(pendingLabelers)
	return applied, duplicated, nil
}

func (s *Store) insertOriginFrameEvents(
	ctx context.Context,
	tx *sql.Tx,
	insertStmt *sql.Stmt,
	pendingLabelers map[string]int64,
	frame OriginFrame,
) (applied int64, duplicated int64, err error) {
	var receivedSec, receivedNsec int64
	if !frame.ReceivedAt.IsZero() {
		recUTC := frame.ReceivedAt.UTC()
		receivedSec = recUTC.Unix()
		receivedNsec = int64(recUTC.Nanosecond())
	}
	for position, event := range frame.Events {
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
		createdAt := encodeTime(createdUTC)
		createdSub := extractSubNano(event.CreatedKey)
		labelerID, err := s.ensureLabelerID(ctx, tx, event.LabelerDID, pendingLabelers)
		if err != nil {
			return 0, 0, fmt.Errorf("insert backfilled label at position %d in origin frame %d: %w",
				position, frame.Seq, err)
		}
		var signature []byte
		if s.storeSignatures {
			signature = event.Signature
		}
		var rawCBOR []byte
		if s.storeRawCBOR {
			rawCBOR = event.RawCBOR
		}
		hash := canonicalHash(event.LabelerDID, event.SubjectURI, event.SubjectCID,
			event.Value, event.Negated, createdAt, expiresAt)
		insert, err := insertStmt.ExecContext(ctx,
			event.UpstreamSequence, position, labelerID,
			event.SubjectURI, event.SubjectCID, event.Value, event.Negated,
			createdUTC.Unix(), int64(createdUTC.Nanosecond()), createdSub,
			expiresSec, expiresNsec,
			receivedSec, receivedNsec,
			signature, rawCBOR, ViaOrigin, hash)
		if err != nil {
			return 0, 0, fmt.Errorf("insert backfilled label at position %d in origin frame %d: %w",
				position, frame.Seq, err)
		}
		rows, err := insert.RowsAffected()
		if err != nil {
			return 0, 0, err
		}
		if rows == 1 {
			applied++
		} else {
			duplicated++
		}
	}
	return applied, duplicated, nil
}

func rejectedCount(frame OriginFrame) int64 {
	if frame.RejectedReason != "" {
		return 1
	}
	return 0
}

// MarkOriginResult records one backfill visit's outcome. Attempts reset to
// zero on any successful visit (even a quiet one) and grow on failures.
func (s *Store) MarkOriginResult(ctx context.Context, did string, outcome OriginOutcome) error {
	if did == "" {
		return errors.New("origin DID is required")
	}
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()
	now := encodeTime(time.Now())
	if outcome.ResolvedEndpoint != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE origins SET endpoint = ?, endpoint_source = ?, updated_at = ? WHERE did = ?`,
			outcome.ResolvedEndpoint, outcome.ResolvedSource, now, did); err != nil {
			return fmt.Errorf("record resolved origin endpoint: %w", err)
		}
	}
	if outcome.Status == OriginDeferred {
		if _, err := tx.ExecContext(ctx, `
			UPDATE origins SET status = ?, attempts = ?, last_error = ?, updated_at = ?
			WHERE did = ?`,
			outcome.Status, outcome.Attempts, outcome.LastError, now, did); err != nil {
			return fmt.Errorf("record deferred origin: %w", err)
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
			UPDATE origins SET status = ?, attempts = ?, last_error = ?, last_attempt_at = ?, updated_at = ?
			WHERE did = ?`,
			outcome.Status, outcome.Attempts, outcome.LastError, now, now, did); err != nil {
			return fmt.Errorf("record origin visit result: %w", err)
		}
	}
	return tx.Commit()
}

// GetOrigin returns one backfill origin by DID.
func (s *Store) GetOrigin(ctx context.Context, did string) (Origin, bool, error) {
	var origin Origin
	row := s.readDB.QueryRowContext(ctx, originColumns+" WHERE o.did = ?", did)
	if err := scanOrigin(row, &origin); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Origin{}, false, nil
		}
		return Origin{}, false, err
	}
	return origin, true, nil
}

// ListOrigins returns one page of backfill origins in DID order.
func (s *Store) ListOrigins(ctx context.Context, query OriginQuery) (OriginPage, error) {
	if query.Limit == 0 {
		query.Limit = defaultLabelerLimit
	}
	if query.Limit < 1 || query.Limit > 200 {
		return OriginPage{}, ErrInvalidLimit
	}
	statement := originColumns
	arguments := []any{}
	if query.AfterDID != "" {
		statement += " WHERE o.did > ?"
		arguments = append(arguments, query.AfterDID)
	}
	statement += " ORDER BY o.did LIMIT ?"
	arguments = append(arguments, query.Limit+1)

	rows, err := s.readDB.QueryContext(ctx, statement, arguments...)
	if err != nil {
		return OriginPage{}, err
	}
	defer rows.Close()

	page := OriginPage{Origins: []Origin{}}
	for rows.Next() {
		var origin Origin
		if err := scanOrigin(rows, &origin); err != nil {
			return OriginPage{}, err
		}
		if len(page.Origins) == query.Limit {
			page.NextDID = page.Origins[query.Limit-1].DID
			break
		}
		page.Origins = append(page.Origins, origin)
	}
	return page, rows.Err()
}

// ListAllOrigins returns every backfill origin in DID order, for the engine's
// scheduler. It is not exposed over the public API.
func (s *Store) ListAllOrigins(ctx context.Context) ([]Origin, error) {
	rows, err := s.readDB.QueryContext(ctx, originColumns+" ORDER BY o.did")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	origins := []Origin{}
	for rows.Next() {
		var origin Origin
		if err := scanOrigin(rows, &origin); err != nil {
			return nil, err
		}
		origins = append(origins, origin)
	}
	return origins, rows.Err()
}

const originColumns = `
	SELECT o.did, o.endpoint, o.endpoint_source, o.status, o.cursor, o.latest_seq, o.earliest_seq,
		o.labels_applied, o.labels_duplicated, o.rejected_messages, o.last_event_at, o.last_attempt_at,
		o.attempts, o.last_error, o.discovered_at, o.discovery_source, r.last_upstream_seq
	FROM origins o
	LEFT JOIN labelers r ON r.did = o.did`

type originScanner interface{ Scan(dest ...any) error }

func scanOrigin(scanner originScanner, origin *Origin) error {
	var latestSeq, earliestSeq, knownUpstreamSeq sql.NullInt64
	var lastEventAt, lastAttemptAt, discoveredAt string
	if err := scanner.Scan(&origin.DID, &origin.Endpoint, &origin.EndpointSource, &origin.Status,
		&origin.Cursor, &latestSeq, &earliestSeq,
		&origin.LabelsApplied, &origin.LabelsDuplicated, &origin.RejectedMessages,
		&lastEventAt, &lastAttemptAt, &origin.Attempts, &origin.LastError,
		&discoveredAt, &origin.DiscoverySource, &knownUpstreamSeq); err != nil {
		return err
	}
	if latestSeq.Valid {
		value := latestSeq.Int64
		origin.LatestSeq = &value
	}
	if earliestSeq.Valid {
		value := earliestSeq.Int64
		origin.EarliestSeq = &value
	}
	if knownUpstreamSeq.Valid && knownUpstreamSeq.Int64 > 0 {
		value := knownUpstreamSeq.Int64
		origin.KnownUpstreamSeq = &value
	}
	var err error
	if origin.LastEventAt, err = decodeTime(lastEventAt); err != nil {
		return err
	}
	if origin.LastAttemptAt, err = decodeTime(lastAttemptAt); err != nil {
		return err
	}
	origin.DiscoveredAt, err = decodeTime(discoveredAt)
	return err
}
