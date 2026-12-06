package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// parkedLookup is assigned to labeled_records.next_lookup for deactivated
// accounts so they sort to the tail of labeled_records_lookup and DueRecords
// never scans past them.
const (
	parkedLookup           int64 = math.MaxInt64
	reactivatedRefreshWait       = 24 * time.Hour
)

// AccountAction identifies an AT Protocol account lifecycle transition.
type AccountAction uint8

const (
	AccountActivate AccountAction = iota + 1
	AccountDeactivate
	AccountDelete
)

// AccountTransition describes one lifecycle transition for a single account DID.
type AccountTransition struct {
	DID    string
	Action AccountAction
	At     time.Time
}

// TransitionStats summarizes the durable changes applied by ApplyAccountTransitions.
type TransitionStats struct {
	Activated     int
	Deactivated   int
	Deleted       int
	DeletedEvents int64
}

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

func (s *Store) loadDeactivatedAccounts(ctx context.Context) error {
	rows, err := s.readDB.QueryContext(ctx, `SELECT did FROM deactivated_accounts`)
	if err != nil {
		return fmt.Errorf("load deactivated accounts: %w", err)
	}
	defer rows.Close()

	loaded := make(map[string]struct{})
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return fmt.Errorf("scan deactivated account: %w", err)
		}
		loaded[did] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.deactivatedMu.Lock()
	s.deactivated = loaded
	s.deactivatedMu.Unlock()
	return nil
}

func (s *Store) isDeactivated(did string) bool {
	if did == "" {
		return false
	}
	s.deactivatedMu.RLock()
	_, ok := s.deactivated[did]
	s.deactivatedMu.RUnlock()
	return ok
}

func (s *Store) hasDeactivatedAccounts() bool {
	s.deactivatedMu.RLock()
	n := len(s.deactivated)
	s.deactivatedMu.RUnlock()
	return n > 0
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
func (s *Store) IsAccountDeactivated(_ context.Context, did string) (bool, error) {
	return s.isDeactivated(did), nil
}

// DeactivateAccount records did as deactivated so read queries hide its labels
// and records while retaining stored rows for instant restoration on
// reactivation.
func (s *Store) DeactivateAccount(ctx context.Context, did string, at time.Time, cursorUS int64) error {
	if did == "" {
		return errors.New("account DID is required")
	}
	_, err := s.ApplyAccountTransitions(ctx, []AccountTransition{{
		DID:    did,
		Action: AccountDeactivate,
		At:     at,
	}}, cursorUS)
	return err
}

// ActivateAccount removes did from deactivated_accounts so its stored labels
// and records become visible again immediately. Returns true if the account
// was previously marked deactivated.
func (s *Store) ActivateAccount(ctx context.Context, did string, cursorUS int64) (bool, error) {
	if did == "" {
		return false, errors.New("account DID is required")
	}
	stats, err := s.ApplyAccountTransitions(ctx, []AccountTransition{{
		DID:    did,
		Action: AccountActivate,
	}}, cursorUS)
	return stats.Activated > 0, err
}

// DeleteAccount permanently purges all stored label events, account label
// state, labeled records, and deactivation status for a deleted account DID.
func (s *Store) DeleteAccount(ctx context.Context, did string, cursorUS int64) (int64, error) {
	if did == "" {
		return 0, errors.New("account DID is required")
	}
	stats, err := s.ApplyAccountTransitions(ctx, []AccountTransition{{
		DID:    did,
		Action: AccountDelete,
	}}, cursorUS)
	return stats.DeletedEvents, err
}

// accountHasStoredData performs fast indexed read-only checks to determine
// whether did has any data in labelview before acquiring the single writer.
func (s *Store) accountHasStoredData(ctx context.Context, did string) (bool, error) {
	if s.isDeactivated(did) {
		return true, nil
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
	return false, nil
}

// ApplyAccountTransitions coalesces a batch of Jetstream account lifecycle
// transitions, skips no-ops using the in-memory deactivated cache and read-only
// probes, and applies all remaining mutations plus cursorUS in one SQLite
// transaction.
func (s *Store) ApplyAccountTransitions(
	ctx context.Context,
	transitions []AccountTransition,
	cursorUS int64,
) (TransitionStats, error) {
	// Coalesce multiple transitions for the same DID, keeping the latest action.
	coalesced := make([]AccountTransition, 0, len(transitions))
	indexByDID := make(map[string]int, len(transitions))
	for _, tr := range transitions {
		if tr.DID == "" {
			return TransitionStats{}, errors.New("account DID is required")
		}
		if idx, exists := indexByDID[tr.DID]; exists {
			coalesced[idx] = tr
		} else {
			indexByDID[tr.DID] = len(coalesced)
			coalesced = append(coalesced, tr)
		}
	}

	// Filter no-ops before acquiring the single SQLite writer.
	effective := make([]AccountTransition, 0, len(coalesced))
	for _, tr := range coalesced {
		switch tr.Action {
		case AccountActivate:
			if s.isDeactivated(tr.DID) {
				effective = append(effective, tr)
			}
		case AccountDeactivate:
			if !s.isDeactivated(tr.DID) {
				effective = append(effective, tr)
			}
		case AccountDelete:
			hasData, err := s.accountHasStoredData(ctx, tr.DID)
			if err != nil {
				return TransitionStats{}, err
			}
			if hasData {
				effective = append(effective, tr)
			}
		default:
			return TransitionStats{}, fmt.Errorf("unknown account action %d", tr.Action)
		}
	}

	if len(effective) == 0 {
		return TransitionStats{}, nil
	}

	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return TransitionStats{}, err
	}
	defer done()
	defer tx.Rollback()

	now := time.Now().UTC()
	nowUnix := now.Unix()
	refreshUnix := now.Add(reactivatedRefreshWait).Unix()

	var stats TransitionStats
	var newlyDeactivated []string
	var newlyCleared []string

	for _, tr := range effective {
		switch tr.Action {
		case AccountDeactivate:
			at := tr.At
			if at.IsZero() {
				at = now
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO deactivated_accounts (did, deactivated_at)
				VALUES (?, ?)
				ON CONFLICT (did) DO UPDATE SET deactivated_at = excluded.deactivated_at`,
				tr.DID, at.UTC().Unix()); err != nil {
				return TransitionStats{}, fmt.Errorf("deactivate account %s: %w", tr.DID, err)
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE labeled_records SET next_lookup = ? WHERE repo = ? AND next_lookup != ?`,
				parkedLookup, tr.DID, parkedLookup); err != nil {
				return TransitionStats{}, fmt.Errorf("park labeled records for %s: %w", tr.DID, err)
			}
			stats.Deactivated++
			newlyDeactivated = append(newlyDeactivated, tr.DID)

		case AccountActivate:
			res, err := tx.ExecContext(ctx, `DELETE FROM deactivated_accounts WHERE did = ?`, tr.DID)
			if err != nil {
				return TransitionStats{}, fmt.Errorf("activate account %s: %w", tr.DID, err)
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE labeled_records
				SET next_lookup = CASE WHEN cid = '' AND created_sec IS NULL THEN ? ELSE ? END
				WHERE repo = ? AND next_lookup = ?`,
				nowUnix, refreshUnix, tr.DID, parkedLookup); err != nil {
				return TransitionStats{}, fmt.Errorf("unpark labeled records for %s: %w", tr.DID, err)
			}
			if affected, _ := res.RowsAffected(); affected > 0 {
				stats.Activated++
			}
			newlyCleared = append(newlyCleared, tr.DID)

		case AccountDelete:
			deletedEvents, err := s.deleteAccountTx(ctx, tx, tr.DID)
			if err != nil {
				return TransitionStats{}, err
			}
			stats.Deleted++
			stats.DeletedEvents += deletedEvents
			newlyCleared = append(newlyCleared, tr.DID)
		}
	}

	if err := advanceJetstreamCursor(ctx, tx, cursorUS); err != nil {
		return TransitionStats{}, err
	}
	if err := tx.Commit(); err != nil {
		return TransitionStats{}, err
	}

	if len(newlyDeactivated) > 0 || len(newlyCleared) > 0 {
		s.deactivatedMu.Lock()
		for _, did := range newlyDeactivated {
			s.deactivated[did] = struct{}{}
		}
		for _, did := range newlyCleared {
			delete(s.deactivated, did)
		}
		s.deactivatedMu.Unlock()
	}
	return stats, nil
}

func (s *Store) deleteAccountTx(ctx context.Context, tx *sql.Tx, did string) (int64, error) {
	profileURI := "at://" + did + "/app.bsky.actor.profile/self"
	prefixStart := "at://" + did + "/"
	prefixEnd := "at://" + did + "0"

	type stateKey struct {
		labelerID int64
		value     string
	}
	type valueDelta struct {
		labelerID int64
		value     string
		applied   int64
		negated   int64
	}
	stateKeys := make(map[stateKey]struct{})
	deltas := make(map[stateKey]*valueDelta)
	addDelta := func(labelerID int64, value string, applied, negated int64, isAccountTarget bool) {
		key := stateKey{labelerID: labelerID, value: value}
		if isAccountTarget {
			stateKeys[key] = struct{}{}
		}
		d := deltas[key]
		if d == nil {
			d = &valueDelta{labelerID: labelerID, value: value}
			deltas[key] = d
		}
		d.applied += applied
		d.negated += negated
	}

	// 1. Collect per-(labeler_id, value) deltas and account_label_state keys in
	// two indexed passes (exact DID + record prefix range).
	didRows, err := tx.QueryContext(ctx, `
		SELECT labeler_id, value,
			sum(CASE WHEN negated = 0 THEN 1 ELSE 0 END),
			sum(CASE WHEN negated != 0 THEN 1 ELSE 0 END)
		FROM label_events
		WHERE subject_uri = ?
		GROUP BY labeler_id, value`, did)
	if err != nil {
		return 0, fmt.Errorf("collect DID event deltas for %s: %w", did, err)
	}
	for didRows.Next() {
		var labelerID, applied, negated int64
		var value string
		if err := didRows.Scan(&labelerID, &value, &applied, &negated); err != nil {
			didRows.Close()
			return 0, err
		}
		addDelta(labelerID, value, applied, negated, true)
	}
	if err := didRows.Err(); err != nil {
		didRows.Close()
		return 0, err
	}
	didRows.Close()

	recRows, err := tx.QueryContext(ctx, `
		SELECT labeler_id, value,
			sum(CASE WHEN negated = 0 THEN 1 ELSE 0 END),
			sum(CASE WHEN negated != 0 THEN 1 ELSE 0 END),
			max(CASE WHEN subject_uri = ? THEN 1 ELSE 0 END)
		FROM label_events
		WHERE subject_uri >= ? AND subject_uri < ?
		GROUP BY labeler_id, value`, profileURI, prefixStart, prefixEnd)
	if err != nil {
		return 0, fmt.Errorf("collect record event deltas for %s: %w", did, err)
	}
	for recRows.Next() {
		var labelerID, applied, negated, hasProfile int64
		var value string
		if err := recRows.Scan(&labelerID, &value, &applied, &negated, &hasProfile); err != nil {
			recRows.Close()
			return 0, err
		}
		addDelta(labelerID, value, applied, negated, hasProfile != 0)
	}
	if err := recRows.Err(); err != nil {
		recRows.Close()
		return 0, err
	}
	recRows.Close()

	// 2. Delete account_label_state rows via exact unique-index lookups.
	for k := range stateKeys {
		valueID, found, err := s.lookupValueID(ctx, k.value)
		if err != nil {
			return 0, fmt.Errorf("lookup value id %q: %w", k.value, err)
		}
		if !found {
			continue
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM account_label_state
			WHERE labeler_id = ? AND value_id = ? AND account_did = ?`,
			k.labelerID, valueID, did); err != nil {
			return 0, fmt.Errorf("delete account label state for %s: %w", did, err)
		}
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
	return deletedDID + deletedRec, nil
}
