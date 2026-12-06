package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// accountDIDFromSubject extracts the owning account DID from either a bare DID
// or a DID-addressed AT-URI (at://<did>/...). Returns empty for other subjects.
func accountDIDFromSubject(subject string) string {
	if strings.HasPrefix(subject, "did:") {
		if strings.ContainsRune(subject, '/') {
			return ""
		}
		return subject
	}
	if strings.HasPrefix(subject, "at://did:") {
		rest := subject[len("at://"):]
		did, _, ok := strings.Cut(rest, "/")
		if ok && did != "" {
			return did
		}
	}
	return ""
}

// JetstreamCursor returns the last persisted Jetstream microsecond cursor,
// or 0 if no Jetstream cursor has been recorded yet.
func (s *Store) JetstreamCursor(ctx context.Context) (int64, error) {
	var cursorUS int64
	err := s.readDB.QueryRowContext(ctx, `SELECT cursor_us FROM jetstream_state WHERE singleton = 1`).Scan(&cursorUS)
	if err != nil {
		return 0, fmt.Errorf("read jetstream cursor: %w", err)
	}
	return cursorUS, nil
}

// SaveJetstreamCursor advances the durable Jetstream microsecond cursor
// monotonically without regressing on out-of-order updates.
func (s *Store) SaveJetstreamCursor(ctx context.Context, cursorUS int64) error {
	if cursorUS <= 0 {
		return nil
	}
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()
	if err := advanceJetstreamCursor(ctx, tx, cursorUS); err != nil {
		return err
	}
	return tx.Commit()
}

func advanceJetstreamCursor(ctx context.Context, tx *sql.Tx, cursorUS int64) error {
	if cursorUS <= 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE jetstream_state
		SET cursor_us = ?, updated_at = ?
		WHERE singleton = 1 AND cursor_us < ?`,
		cursorUS, time.Now().UTC().Unix(), cursorUS)
	if err != nil {
		return fmt.Errorf("advance jetstream cursor: %w", err)
	}
	return nil
}

// IsAccountDeactivated reports whether did is currently marked deactivated.
func (s *Store) IsAccountDeactivated(ctx context.Context, did string) (bool, error) {
	if did == "" {
		return false, nil
	}
	var one int
	err := s.readDB.QueryRowContext(ctx, `SELECT 1 FROM deactivated_accounts WHERE did = ?`, did).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check deactivated account %s: %w", did, err)
	}
	return true, nil
}

// DeactivateAccount records did as deactivated so read queries hide its labels
// and records while retaining stored rows for instant restoration on
// reactivation.
func (s *Store) DeactivateAccount(ctx context.Context, did string, at time.Time, cursorUS int64) error {
	if did == "" {
		return errors.New("account DID is required")
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO deactivated_accounts (did, deactivated_at)
		VALUES (?, ?)
		ON CONFLICT (did) DO UPDATE SET deactivated_at = excluded.deactivated_at`,
		did, at.UTC().Unix()); err != nil {
		return fmt.Errorf("deactivate account %s: %w", did, err)
	}
	if err := advanceJetstreamCursor(ctx, tx, cursorUS); err != nil {
		return err
	}
	return tx.Commit()
}

// ActivateAccount removes did from deactivated_accounts so its stored labels
// and records become visible again immediately. Returns true if the account
// was previously marked deactivated.
func (s *Store) ActivateAccount(ctx context.Context, did string, cursorUS int64) (bool, error) {
	if did == "" {
		return false, errors.New("account DID is required")
	}
	deactivated, err := s.IsAccountDeactivated(ctx, did)
	if err != nil {
		return false, err
	}
	if !deactivated {
		return false, nil
	}

	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return false, err
	}
	defer done()
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `DELETE FROM deactivated_accounts WHERE did = ?`, did)
	if err != nil {
		return false, fmt.Errorf("activate account %s: %w", did, err)
	}
	if err := advanceJetstreamCursor(ctx, tx, cursorUS); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	affected, _ := res.RowsAffected()
	return affected > 0, nil
}

// accountHasStoredData performs fast indexed read-only checks to determine
// whether did has any data in labelview before acquiring the single writer.
func (s *Store) accountHasStoredData(ctx context.Context, did string) (bool, error) {
	deactivated, err := s.IsAccountDeactivated(ctx, did)
	if err != nil || deactivated {
		return deactivated, err
	}
	var one int
	if err := s.readDB.QueryRowContext(ctx,
		`SELECT 1 FROM labeled_records WHERE repo = ? LIMIT 1`, did).Scan(&one); err == nil {
		return true, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err := s.readDB.QueryRowContext(ctx,
		`SELECT 1 FROM label_events WHERE subject_uri = ? LIMIT 1`, did).Scan(&one); err == nil {
		return true, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	prefixStart := "at://" + did + "/"
	prefixEnd := "at://" + did + "0"
	if err := s.readDB.QueryRowContext(ctx,
		`SELECT 1 FROM label_events WHERE subject_uri >= ? AND subject_uri < ? LIMIT 1`,
		prefixStart, prefixEnd).Scan(&one); err == nil {
		return true, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	return false, nil
}

// DeleteAccount permanently purges all stored label events, account label
// state, labeled records, and deactivation status for a deleted account DID.
// Every query uses an existing index so deletion never scans large tables.
func (s *Store) DeleteAccount(ctx context.Context, did string, cursorUS int64) (int64, error) {
	if did == "" {
		return 0, errors.New("account DID is required")
	}
	hasData, err := s.accountHasStoredData(ctx, did)
	if err != nil || !hasData {
		return 0, err
	}

	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return 0, err
	}
	defer done()
	defer tx.Rollback()

	profileURI := "at://" + did + "/app.bsky.actor.profile/self"
	prefixStart := "at://" + did + "/"
	prefixEnd := "at://" + did + "0"

	// 1. Delete account_label_state rows via exact PK/unique-index lookups
	// derived from the account's DID and profile label_events (avoiding a full
	// scan of account_label_state, which has no leading account_did index).
	type stateKey struct {
		labelerID int64
		value     string
	}
	var stateKeys []stateKey
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT labeler_id, value
		FROM label_events
		WHERE subject_uri IN (?, ?)`, did, profileURI)
	if err != nil {
		return 0, fmt.Errorf("collect account label state keys for %s: %w", did, err)
	}
	for rows.Next() {
		var k stateKey
		if err := rows.Scan(&k.labelerID, &k.value); err != nil {
			rows.Close()
			return 0, err
		}
		stateKeys = append(stateKeys, k)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	for _, k := range stateKeys {
		var valueID int64
		err := tx.QueryRowContext(ctx, `SELECT id FROM label_values WHERE value = ?`, k.value).Scan(&valueID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("lookup value id %q: %w", k.value, err)
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM account_label_state
			WHERE labeler_id = ? AND value_id = ? AND account_did = ?`,
			k.labelerID, valueID, did); err != nil {
			return 0, fmt.Errorf("delete account label state for %s: %w", did, err)
		}
	}

	// 2. Collect per-(labeler_id, value) counts across all events being removed
	// so labeler_values summary counts remain accurate after deletion.
	type valueDelta struct {
		labelerID int64
		value     string
		applied   int64
		negated   int64
	}
	deltas := make(map[stateKey]*valueDelta)
	collectDeltas := func(query string, args ...any) error {
		r, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		defer r.Close()
		for r.Next() {
			var labelerID, applied, negated int64
			var value string
			if err := r.Scan(&labelerID, &value, &applied, &negated); err != nil {
				return err
			}
			key := stateKey{labelerID: labelerID, value: value}
			d := deltas[key]
			if d == nil {
				d = &valueDelta{labelerID: labelerID, value: value}
				deltas[key] = d
			}
			d.applied += applied
			d.negated += negated
		}
		return r.Err()
	}
	if err := collectDeltas(`
		SELECT labeler_id, value,
			sum(CASE WHEN negated = 0 THEN 1 ELSE 0 END),
			sum(CASE WHEN negated != 0 THEN 1 ELSE 0 END)
		FROM label_events
		WHERE subject_uri = ?
		GROUP BY labeler_id, value`, did); err != nil {
		return 0, fmt.Errorf("collect DID event deltas for %s: %w", did, err)
	}
	if err := collectDeltas(`
		SELECT labeler_id, value,
			sum(CASE WHEN negated = 0 THEN 1 ELSE 0 END),
			sum(CASE WHEN negated != 0 THEN 1 ELSE 0 END)
		FROM label_events
		WHERE subject_uri >= ? AND subject_uri < ?
		GROUP BY labeler_id, value`, prefixStart, prefixEnd); err != nil {
		return 0, fmt.Errorf("collect record event deltas for %s: %w", did, err)
	}

	// 3. Delete all label_events targeting this DID or its records.
	resDID, err := tx.ExecContext(ctx, `DELETE FROM label_events WHERE subject_uri = ?`, did)
	if err != nil {
		return 0, fmt.Errorf("delete DID label events for %s: %w", did, err)
	}
	resRec, err := tx.ExecContext(ctx, `
		DELETE FROM label_events WHERE subject_uri >= ? AND subject_uri < ?`,
		prefixStart, prefixEnd)
	if err != nil {
		return 0, fmt.Errorf("delete record label events for %s: %w", did, err)
	}
	deletedDID, _ := resDID.RowsAffected()
	deletedRec, _ := resRec.RowsAffected()

	// 4. Decrement labeler_values summary counts and drop rows reduced to zero.
	for _, d := range deltas {
		if _, err := tx.ExecContext(ctx, `
			UPDATE labeler_values
			SET applied_count = max(0, applied_count - ?),
				negated_count = max(0, negated_count - ?)
			WHERE labeler_id = ? AND value = ?`,
			d.applied, d.negated, d.labelerID, d.value); err != nil {
			return 0, fmt.Errorf("decrement labeler_values for %s: %w", did, err)
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM labeler_values
			WHERE labeler_id = ? AND value = ? AND applied_count <= 0 AND negated_count <= 0`,
			d.labelerID, d.value); err != nil {
			return 0, fmt.Errorf("prune empty labeler_values for %s: %w", did, err)
		}
	}

	// 5. Delete indexed records and any deactivation entry.
	if _, err := tx.ExecContext(ctx, `DELETE FROM labeled_records WHERE repo = ?`, did); err != nil {
		return 0, fmt.Errorf("delete labeled records for %s: %w", did, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM deactivated_accounts WHERE did = ?`, did); err != nil {
		return 0, fmt.Errorf("delete deactivated account entry for %s: %w", did, err)
	}
	if err := advanceJetstreamCursor(ctx, tx, cursorUS); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return deletedDID + deletedRec, nil
}
