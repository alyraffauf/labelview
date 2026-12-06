package store

import (
	"context"
	"database/sql"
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
	Status           string
	ExpiresAt        *time.Time
}

// AccountPosition identifies one row in a paginated labeled-accounts listing.
type AccountPosition struct {
	TimeUS int64 `json:"t"`
	ID     int64 `json:"id"`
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
	if err != nil || !found {
		return []LabeledAccount{}, nil, err
	}
	valueID, found, err := s.lookupValueID(ctx, query.Value)
	if err != nil || !found {
		return []LabeledAccount{}, nil, err
	}

	now := query.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUS := timeToMicros(now)

	statement := `SELECT
		id, account_did,
		did_us, did_upstream_seq, did_batch_pos, did_event_id, did_until_us,
		profile_us, profile_upstream_seq, profile_batch_pos, profile_event_id, profile_until_us,
		latest_us, active_until_us
	FROM account_label_state
	WHERE labeler_id = ? AND value_id = ?`
	if s.hasDeactivatedAccounts() {
		statement += ` AND NOT EXISTS (SELECT 1 FROM deactivated_accounts d WHERE d.did = account_label_state.account_did)`
	}
	args := []any{labelerID, valueID}

	if query.ActiveOnly {
		statement += ` AND active_until_us IS NOT NULL AND active_until_us > ?`
		args = append(args, nowUS)
	}
	if query.Before.ID > 0 {
		cmp := "<"
		if query.Reverse {
			cmp = ">"
		}
		statement += " AND (latest_us, id) " + cmp + " (?, ?)"
		args = append(args, query.Before.TimeUS, query.Before.ID)
	}

	order := " ORDER BY latest_us DESC, id DESC LIMIT ?"
	if query.Reverse {
		order = " ORDER BY latest_us ASC, id ASC LIMIT ?"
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
				TimeUS: timeToMicros(last.LatestActivityAt),
				ID:     last.ID,
			}, nil
		}
		var (
			id                             int64
			accountDID                     string
			didUS, didSeq, didPos, didEvID int64
			didUntil                       sql.NullInt64
			profUS, profSeq, profPos, pEv  int64
			profUntil                      sql.NullInt64
			latestUS                       int64
			activeUntil                    sql.NullInt64
		)
		if err := rows.Scan(
			&id, &accountDID,
			&didUS, &didSeq, &didPos, &didEvID, &didUntil,
			&profUS, &profSeq, &profPos, &pEv, &profUntil,
			&latestUS, &activeUntil,
		); err != nil {
			return nil, nil, err
		}
		status, expiresAt := resolveAccountStatus(
			didEvID, didUS, didSeq, didPos, didUntil,
			pEv, profUS, profSeq, profPos, profUntil,
			activeUntil, nowUS,
		)
		accounts = append(accounts, LabeledAccount{
			ID:               id,
			DID:              accountDID,
			LatestActivityAt: microsToTime(latestUS),
			Status:           status,
			ExpiresAt:        expiresAt,
		})
	}
	return accounts, nil, rows.Err()
}

func resolveAccountStatus(
	didEvID, didUS, didSeq, didPos int64, didUntil sql.NullInt64,
	profEvID, profUS, profSeq, profPos int64, profUntil sql.NullInt64,
	activeUntil sql.NullInt64,
	nowUS int64,
) (string, *time.Time) {
	if activeUntil.Valid && (activeUntil.Int64 == permanentUntilUS || activeUntil.Int64 > nowUS) {
		if activeUntil.Int64 == permanentUntilUS {
			return AccountLabelActive, nil
		}
		t := microsToTime(activeUntil.Int64)
		return AccountLabelActive, &t
	}

	didPresent := didEvID > 0
	profPresent := profEvID > 0
	didExpired := didPresent && didUntil.Valid
	profExpired := profPresent && profUntil.Valid

	switch {
	case didPresent && !profPresent:
		if didExpired {
			t := microsToTime(didUntil.Int64)
			return AccountLabelExpired, &t
		}
		return AccountLabelRemoved, nil
	case !didPresent && profPresent:
		if profExpired {
			t := microsToTime(profUntil.Int64)
			return AccountLabelExpired, &t
		}
		return AccountLabelRemoved, nil
	case didExpired && profExpired:
		t := microsToTime(activeUntil.Int64)
		return AccountLabelExpired, &t
	case !didExpired && !profExpired:
		return AccountLabelRemoved, nil
	default:
		// One target expired and the other was explicitly removed; reflect the
		// state of whichever target had the more recent event.
		if compareTargetEvent(didUS, didSeq, didPos, didEvID, profUS, profSeq, profPos, profEvID) >= 0 {
			if didExpired {
				t := microsToTime(didUntil.Int64)
				return AccountLabelExpired, &t
			}
			return AccountLabelRemoved, nil
		}
		if profExpired {
			t := microsToTime(profUntil.Int64)
			return AccountLabelExpired, &t
		}
		return AccountLabelRemoved, nil
	}
}

func compareTargetEvent(aUS, aSeq, aPos, aID, bUS, bSeq, bPos, bID int64) int {
	for _, pair := range [][2]int64{{aUS, bUS}, {aSeq, bSeq}, {aPos, bPos}, {aID, bID}} {
		if pair[0] != pair[1] {
			if pair[0] > pair[1] {
				return 1
			}
			return -1
		}
	}
	return 0
}
