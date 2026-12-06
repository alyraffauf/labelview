package store

import (
	"context"
	"database/sql"
	"math"
	"time"
)

// Indexed account-label status values returned by ListLabeledAccounts.
const (
	AccountLabelActive  = "active"
	AccountLabelRemoved = "removed"
	AccountLabelExpired = "expired"
)

// LabeledAccount summarizes one distinct account's indexed label state for a
// (labeler, value) pair across both direct DID and app.bsky.actor.profile/self
// targets.
type LabeledAccount struct {
	ID               int64
	DID              string
	LatestActivityAt time.Time
	LatestSub        string
	Status           string
	ExpiresAt        *time.Time
}

// AccountPosition identifies one row in a paginated labeled-accounts listing.
type AccountPosition struct {
	Sec  int64  `json:"sec"`
	Nsec int64  `json:"nsec,omitempty"`
	Sub  string `json:"sub,omitempty"`
	ID   int64  `json:"id"`
}

// AccountQuery selects a page of distinct accounts labeled by one issuer with
// an exact label value.
type AccountQuery struct {
	LabelerDID string
	Value      string
	ActiveOnly bool
	Reverse    bool
	Before     AccountPosition
	Limit      int
	// Now overrides the clock used for expiry checks when non-zero (for tests).
	Now time.Time
}

// ListLabeledAccounts pages distinct accounts labeled by query.LabelerDID with
// exact value query.Value, combining direct DID and app.bsky.actor.profile/self
// targets per account DID.
func (s *Store) ListLabeledAccounts(ctx context.Context, query AccountQuery) ([]LabeledAccount, *AccountPosition, error) {
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 200 {
		return nil, nil, ErrInvalidLimit
	}
	labelerID, found, err := s.lookupLabelerID(ctx, query.LabelerDID)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return []LabeledAccount{}, nil, nil
	}
	valueID, found, err := s.lookupValueID(ctx, query.Value)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return []LabeledAccount{}, nil, nil
	}

	now := query.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowSec, nowNsec := now.Unix(), int64(now.Nanosecond())

	statement := `SELECT
		id, account_did,
		did_sec, did_nsec, did_sub, did_upstream_seq, did_batch_pos, did_event_id, did_until_sec, did_until_nsec,
		profile_sec, profile_nsec, profile_sub, profile_upstream_seq, profile_batch_pos, profile_event_id, profile_until_sec, profile_until_nsec,
		latest_sec, latest_nsec, latest_sub, active_until_sec, active_until_nsec
	FROM account_label_state
	WHERE labeler_id = ? AND value_id = ?`
	if s.hasDeactivatedAccounts() {
		statement += ` AND NOT EXISTS (SELECT 1 FROM deactivated_accounts d WHERE d.did = account_label_state.account_did)`
	}
	args := []any{labelerID, valueID}

	if query.ActiveOnly {
		statement += ` AND active_until_sec IS NOT NULL
			AND (active_until_sec > ? OR (active_until_sec = ? AND active_until_nsec > ?))`
		args = append(args, nowSec, nowSec, nowNsec)
	}
	if query.Before.ID > 0 {
		cmp := "<"
		if query.Reverse {
			cmp = ">"
		}
		statement += " AND (latest_sec, latest_nsec, latest_sub, id) " + cmp + " (?, ?, ?, ?)"
		args = append(args, query.Before.Sec, query.Before.Nsec, query.Before.Sub, query.Before.ID)
	}

	order := " ORDER BY latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC LIMIT ?"
	if query.Reverse {
		order = " ORDER BY latest_sec ASC, latest_nsec ASC, latest_sub ASC, id ASC LIMIT ?"
	}
	rows, err := s.readDB.QueryContext(ctx, statement+order, append(args, query.Limit+1)...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	accounts := make([]LabeledAccount, 0, query.Limit)
	for rows.Next() {
		if len(accounts) == query.Limit {
			last := accounts[query.Limit-1]
			return accounts, &AccountPosition{
				Sec:  last.LatestActivityAt.Unix(),
				Nsec: int64(last.LatestActivityAt.Nanosecond()),
				Sub:  last.LatestSub,
				ID:   last.ID,
			}, nil
		}
		var (
			id                                         int64
			accountDID                                 string
			didSec, didNsec, didSeq, didPos, didEvID   int64
			didSub                                     string
			didUntil                                   sql.NullInt64
			didUntilNsec                               int64
			profSec, profNsec, profSeq, profPos, pEvID int64
			profSub                                    string
			profUntil                                  sql.NullInt64
			profUntilNsec                              int64
			latestSec, latestNsec                      int64
			latestSub                                  string
			activeUntil                                sql.NullInt64
			activeUntilNsec                            int64
		)
		if err := rows.Scan(
			&id, &accountDID,
			&didSec, &didNsec, &didSub, &didSeq, &didPos, &didEvID, &didUntil, &didUntilNsec,
			&profSec, &profNsec, &profSub, &profSeq, &profPos, &pEvID, &profUntil, &profUntilNsec,
			&latestSec, &latestNsec, &latestSub, &activeUntil, &activeUntilNsec,
		); err != nil {
			return nil, nil, err
		}
		status, expiresAt := resolveAccountStatus(
			didEvID, didSec, didNsec, didSub, didSeq, didPos, didUntil, didUntilNsec,
			pEvID, profSec, profNsec, profSub, profSeq, profPos, profUntil, profUntilNsec,
			activeUntil, activeUntilNsec,
			nowSec, nowNsec,
		)
		accounts = append(accounts, LabeledAccount{
			ID:               id,
			DID:              accountDID,
			LatestActivityAt: time.Unix(latestSec, latestNsec).UTC(),
			LatestSub:        latestSub,
			Status:           status,
			ExpiresAt:        expiresAt,
		})
	}
	return accounts, nil, rows.Err()
}

func resolveAccountStatus(
	didEvID, didSec, didNsec int64, didSub string, didSeq, didPos int64, didUntil sql.NullInt64, didUntilNsec int64,
	profEvID, profSec, profNsec int64, profSub string, profSeq, profPos int64, profUntil sql.NullInt64, profUntilNsec int64,
	activeUntil sql.NullInt64, activeUntilNsec int64,
	nowSec, nowNsec int64,
) (string, *time.Time) {
	if activeUntil.Valid && (activeUntil.Int64 == math.MaxInt64 ||
		activeUntil.Int64 > nowSec || (activeUntil.Int64 == nowSec && activeUntilNsec > nowNsec)) {
		if activeUntil.Int64 == math.MaxInt64 {
			return AccountLabelActive, nil
		}
		t := time.Unix(activeUntil.Int64, activeUntilNsec).UTC()
		return AccountLabelActive, &t
	}

	didPresent := didEvID > 0
	profPresent := profEvID > 0
	didExpired := didPresent && didUntil.Valid
	profExpired := profPresent && profUntil.Valid

	switch {
	case didPresent && !profPresent:
		if didExpired {
			t := time.Unix(didUntil.Int64, didUntilNsec).UTC()
			return AccountLabelExpired, &t
		}
		return AccountLabelRemoved, nil
	case !didPresent && profPresent:
		if profExpired {
			t := time.Unix(profUntil.Int64, profUntilNsec).UTC()
			return AccountLabelExpired, &t
		}
		return AccountLabelRemoved, nil
	case didExpired && profExpired:
		t := time.Unix(activeUntil.Int64, activeUntilNsec).UTC()
		return AccountLabelExpired, &t
	case !didExpired && !profExpired:
		return AccountLabelRemoved, nil
	default:
		// One target expired and the other was explicitly removed; reflect the
		// state of whichever target had the more recent event.
		if compareTargetEvent(didSec, didNsec, didSub, didSeq, didPos, didEvID,
			profSec, profNsec, profSub, profSeq, profPos, profEvID) >= 0 {
			if didExpired {
				t := time.Unix(didUntil.Int64, didUntilNsec).UTC()
				return AccountLabelExpired, &t
			}
			return AccountLabelRemoved, nil
		}
		if profExpired {
			t := time.Unix(profUntil.Int64, profUntilNsec).UTC()
			return AccountLabelExpired, &t
		}
		return AccountLabelRemoved, nil
	}
}

func compareTargetEvent(
	aSec, aNsec int64, aSub string, aSeq, aPos, aID int64,
	bSec, bNsec int64, bSub string, bSeq, bPos, bID int64,
) int {
	if aSec != bSec {
		if aSec > bSec {
			return 1
		}
		return -1
	}
	if aNsec != bNsec {
		if aNsec > bNsec {
			return 1
		}
		return -1
	}
	if aSub != bSub {
		if aSub > bSub {
			return 1
		}
		return -1
	}
	if aSeq != bSeq {
		if aSeq > bSeq {
			return 1
		}
		return -1
	}
	if aPos != bPos {
		if aPos > bPos {
			return 1
		}
		return -1
	}
	if aID != bID {
		if aID > bID {
			return 1
		}
		return -1
	}
	return 0
}
