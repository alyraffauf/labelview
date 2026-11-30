package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

func (s *Store) ApplyFrame(ctx context.Context, frame Frame) error {
	return s.ApplyFrames(ctx, []Frame{frame})
}

// ApplyFrames atomically claims every new relay sequence in frames and applies
// all label events, labeler updates, service declarations, and gaps in a
// single prioritized SQLite transaction.
func (s *Store) ApplyFrames(ctx context.Context, frames []Frame) error {
	if len(frames) == 0 {
		return nil
	}
	for _, frame := range frames {
		if frame.Sequence <= 0 {
			return errors.New("relay frame sequence must be positive")
		}
		if frame.Quarantine != nil && frame.Quarantine.Reason == "" {
			return errors.New("quarantined frame requires a reason")
		}
	}

	tx, done, err := s.beginRelayWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()

	var insertStmt *sql.Stmt
	var quarantineStmt *sql.Stmt
	pendingLabelers := make(map[string]int64)
	for _, frame := range frames {
		// Claim the sequence before writing frame contents. A failed write rolls back the cursor too.
		result, err := tx.ExecContext(ctx, `
			UPDATE relay_state SET cursor = ?, last_frame_at = ?
			WHERE singleton = 1 AND cursor < ?`,
			frame.Sequence, encodeTime(frame.ReceivedAt), frame.Sequence)
		if err != nil {
			return fmt.Errorf("advance relay cursor: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			continue
		}

		if frame.Quarantine != nil {
			if quarantineStmt == nil {
				quarantineStmt, err = tx.PrepareContext(ctx, `
					INSERT INTO quarantined_frames (sequence, reason, raw, received_at)
					VALUES (?, ?, ?, ?)
					ON CONFLICT (sequence) DO NOTHING`)
				if err != nil {
					return fmt.Errorf("prepare quarantine insert: %w", err)
				}
				defer quarantineStmt.Close()
			}
			raw := frame.Quarantine.Raw
			if !s.storeQuarantineRaw {
				raw = []byte{}
			}
			receivedAt := frame.Quarantine.ReceivedAt
			if receivedAt.IsZero() {
				receivedAt = frame.ReceivedAt
			}
			if _, err := quarantineStmt.ExecContext(ctx,
				frame.Sequence, frame.Quarantine.Reason, raw, encodeTime(receivedAt)); err != nil {
				return fmt.Errorf("record quarantined frame %d: %w", frame.Sequence, err)
			}
			for _, gap := range frame.Gaps {
				if err := insertGap(ctx, tx, gap); err != nil {
					return err
				}
			}
			continue
		}

		if err := upsertLabelers(ctx, tx, frame.Labelers, false); err != nil {
			return err
		}
		if len(frame.Events) > 0 && insertStmt == nil {
			insertStmt, err = tx.PrepareContext(ctx, `
				INSERT INTO label_events (sequence, upstream_sequence, batch_position, labeler_id,
					subject_uri, subject_cid, value, negated,
					created_sec, created_nsec, created_sub,
					expires_sec, expires_nsec,
					received_sec, received_nsec,
					signature, raw_cbor, via, canonical_hash)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT DO NOTHING`)
			if err != nil {
				return fmt.Errorf("prepare relay label insert: %w", err)
			}
			defer insertStmt.Close()
		}
		for _, event := range frame.Events {
			receivedAt := event.ReceivedAt
			if receivedAt.IsZero() {
				receivedAt = frame.ReceivedAt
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
			createdAt := encodeTime(createdUTC)
			createdSub := extractSubNano(event.CreatedKey)
			var receivedSec, receivedNsec int64
			if !receivedAt.IsZero() {
				recUTC := receivedAt.UTC()
				receivedSec = recUTC.Unix()
				receivedNsec = int64(recUTC.Nanosecond())
			}
			labelerID, err := s.ensureLabelerID(ctx, tx, event.LabelerDID, pendingLabelers)
			if err != nil {
				return fmt.Errorf("insert label at position %d in relay frame %d: %w",
					event.BatchPosition, frame.Sequence, err)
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
			// The label's canonical identity may already have been backfilled
			// from the labeler's own stream; keep the first copy and let the
			// cursor claim proceed either way.
			_, err = insertStmt.ExecContext(ctx,
				frame.Sequence, event.UpstreamSequence, event.BatchPosition, labelerID,
				event.SubjectURI, event.SubjectCID, event.Value, event.Negated,
				createdUTC.Unix(), int64(createdUTC.Nanosecond()), createdSub,
				expiresSec, expiresNsec,
				receivedSec, receivedNsec,
				signature, rawCBOR, ViaRelay, hash)
			if err != nil {
				return fmt.Errorf("insert label at position %d in relay frame %d: %w",
					event.BatchPosition, frame.Sequence, err)
			}
		}
		if frame.Service != nil {
			_, err := tx.ExecContext(ctx, `
				INSERT INTO service_events (sequence, labeler_did, operation, collection, record, received_at)
				VALUES (?, ?, ?, ?, ?, ?)`,
				frame.Sequence, frame.Service.LabelerDID, frame.Service.Operation,
				frame.Service.Collection, frame.Service.Record, encodeTime(frame.ReceivedAt))
			if err != nil {
				return fmt.Errorf("insert service event in relay frame %d: %w", frame.Sequence, err)
			}
			if err := discoverOriginFromService(ctx, tx, frame.Service, encodeTime(frame.ReceivedAt)); err != nil {
				return err
			}
		}
		for _, gap := range frame.Gaps {
			if err := insertGap(ctx, tx, gap); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.cacheLabelerIDs(pendingLabelers)
	return nil
}

// discoverOriginFromService records the declaring DID as a labeler so
// declarations absent from the registry snapshot are still reflected promptly
// in the registry view. A tombstoned (delisted) DID is not resurrected. When
// service.DiscoverOrigin is set (the declaration collection matched the
// configured inventory), the backfill origin is recorded in the same
// transaction so cursor and discovery state never drift.
func discoverOriginFromService(ctx context.Context, tx *sql.Tx, service *Service, receivedAt string) error {
	if service.Operation != "create" && service.Operation != "update" {
		return nil
	}
	declarations, err := json.Marshal([]string{service.Collection})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO labelers (did, endpoint, source, enabled, created_at, updated_at,
			last_upstream_seq, declarations)
		SELECT ?, '', 'stream', 1, '', '', NULL, ?
		WHERE NOT EXISTS (SELECT 1 FROM labelers WHERE did = ?)
			AND NOT EXISTS (SELECT 1 FROM delisted_labelers WHERE did = ?)`,
		service.LabelerDID, string(declarations), service.LabelerDID, service.LabelerDID)
	if err != nil {
		return fmt.Errorf("discover labeler from service event in relay frame: %w", err)
	}
	if service.DiscoverOrigin {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO origins (did, discovered_at, discovery_source, updated_at)
			VALUES (?, ?, 'declaration', ?)
			ON CONFLICT (did) DO NOTHING`,
			service.LabelerDID, receivedAt, receivedAt); err != nil {
			return fmt.Errorf("record declared origin %q: %w", service.LabelerDID, err)
		}
	}
	return nil
}

// QuarantineFrame durably records a deterministically rejected frame, claims
// its relay sequence, and applies pending gaps — atomically.
func (s *Store) QuarantineFrame(ctx context.Context, quarantine Quarantine) error {
	if quarantine.Sequence <= 0 {
		return errors.New("quarantined frame sequence must be positive")
	}
	if quarantine.Reason == "" {
		return errors.New("quarantined frame requires a reason")
	}

	tx, done, err := s.beginRelayWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()

	result, err := tx.ExecContext(ctx, `
		UPDATE relay_state SET cursor = ?, last_frame_at = ?
		WHERE singleton = 1 AND cursor < ?`,
		quarantine.Sequence, encodeTime(quarantine.ReceivedAt), quarantine.Sequence)
	if err != nil {
		return fmt.Errorf("advance relay cursor: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil || affected == 0 {
		return err
	}
	raw := quarantine.Raw
	if !s.storeQuarantineRaw {
		raw = []byte{}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO quarantined_frames (sequence, reason, raw, received_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (sequence) DO NOTHING`,
		quarantine.Sequence, quarantine.Reason, raw, encodeTime(quarantine.ReceivedAt)); err != nil {
		return fmt.Errorf("record quarantined frame %d: %w", quarantine.Sequence, err)
	}
	for _, gap := range quarantine.Gaps {
		if err := insertGap(ctx, tx, gap); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListQuarantinedFrames returns quarantined relay frames in sequence order.
func (s *Store) ListQuarantinedFrames(ctx context.Context) ([]QuarantinedFrame, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT sequence, reason, raw, received_at FROM quarantined_frames ORDER BY sequence`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	frames := []QuarantinedFrame{}
	for rows.Next() {
		var frame QuarantinedFrame
		var receivedAt string
		if err := rows.Scan(&frame.Sequence, &frame.Reason, &frame.Raw, &receivedAt); err != nil {
			return nil, err
		}
		if frame.ReceivedAt, err = decodeTime(receivedAt); err != nil {
			return nil, err
		}
		frames = append(frames, frame)
	}
	return frames, rows.Err()
}

type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) RecordGap(ctx context.Context, gap Gap) error {
	return insertGap(ctx, s.db, gap)
}

// ListGaps returns recorded replay gaps in detection order.
func (s *Store) ListGaps(ctx context.Context) ([]Gap, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT from_sequence, to_sequence, reason, detected_at FROM replay_gaps ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	gaps := []Gap{}
	for rows.Next() {
		var gap Gap
		var detectedAt string
		if err := rows.Scan(&gap.FromSequence, &gap.ToSequence, &gap.Reason, &detectedAt); err != nil {
			return nil, err
		}
		if gap.DetectedAt, err = decodeTime(detectedAt); err != nil {
			return nil, err
		}
		gaps = append(gaps, gap)
	}
	return gaps, rows.Err()
}

func insertGap(ctx context.Context, db executor, gap Gap) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO replay_gaps (from_sequence, to_sequence, reason, detected_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (from_sequence, to_sequence, reason) DO NOTHING`,
		gap.FromSequence, gap.ToSequence, gap.Reason, encodeTime(gap.DetectedAt))
	if err != nil {
		return fmt.Errorf("record replay gap: %w", err)
	}
	return nil
}

func (s *Store) State(ctx context.Context) (State, error) {
	var state State
	var lastFrameAt string
	var gap Gap
	var gapAt sql.NullString
	err := s.readDB.QueryRowContext(ctx, `
		SELECT cursor, last_frame_at, (SELECT count(*) FROM replay_gaps),
			(SELECT count(*) FROM quarantined_frames),
			coalesce(from_sequence, 0), coalesce(to_sequence, 0), coalesce(reason, ''), detected_at
		FROM relay_state
		LEFT JOIN replay_gaps ON replay_gaps.id = (SELECT max(id) FROM replay_gaps)
		WHERE relay_state.singleton = 1`).
		Scan(&state.Cursor, &lastFrameAt, &state.GapCount, &state.QuarantineCount,
			&gap.FromSequence, &gap.ToSequence, &gap.Reason, &gapAt)
	if err != nil {
		return State{}, fmt.Errorf("read relay state: %w", err)
	}
	state.LastFrameAt, err = decodeTime(lastFrameAt)
	if err != nil {
		return State{}, err
	}
	if gapAt.Valid {
		gap.DetectedAt, err = decodeTime(gapAt.String)
		if err != nil {
			return State{}, err
		}
		state.LastGap = &gap
	}
	return state, nil
}
