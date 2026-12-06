package store

import (
	"context"
	"time"
)

// LabelerValue summarizes one distinct label value emitted by a labeler DID
// across all target types (accounts, profiles, posts, lists, and other records).
type LabelerValue struct {
	Value            string
	AppliedCount     int64
	NegatedCount     int64
	FirstSeenAt      time.Time
	LatestActivityAt time.Time
}

// LabelerValuePosition identifies one row in a paginated labeler-values listing.
type LabelerValuePosition struct {
	TimeUS int64  `json:"t"`
	Value  string `json:"val"`
}

// LabelerValueQuery selects a page of distinct label values used by one labeler.
type LabelerValueQuery struct {
	LabelerDID string
	Before     LabelerValuePosition
	Limit      int
}

// ListLabelerValues pages distinct label values emitted by query.LabelerDID,
// ordered newest activity first (ties broken by ascending value).
func (s *Store) ListLabelerValues(ctx context.Context, query LabelerValueQuery) ([]LabelerValue, *LabelerValuePosition, error) {
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 200 {
		return nil, nil, ErrInvalidLimit
	}
	issuer, found, err := s.lookupLabelerID(ctx, query.LabelerDID)
	if err != nil || !found {
		return []LabelerValue{}, nil, err
	}

	stmt := `SELECT v.value, lv.applied_count, lv.negated_count, lv.first_us, lv.latest_us
		FROM labeler_values lv
		JOIN label_values v ON v.id = lv.value_id
		WHERE lv.labeler_id = ?`
	args := []any{issuer}
	if query.Before.Value != "" {
		stmt += ` AND (lv.latest_us < ? OR (lv.latest_us = ? AND v.value > ?))`
		args = append(args, query.Before.TimeUS, query.Before.TimeUS, query.Before.Value)
	}
	stmt += " ORDER BY lv.latest_us DESC, v.value ASC LIMIT ?"
	args = append(args, query.Limit+1)

	rows, err := s.readDB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	values := make([]LabelerValue, 0, query.Limit)
	for rows.Next() {
		if len(values) == query.Limit {
			last := values[query.Limit-1]
			return values, &LabelerValuePosition{
				TimeUS: timeToMicros(last.LatestActivityAt),
				Value:  last.Value,
			}, nil
		}
		var item LabelerValue
		var firstUS, latestUS int64
		if err := rows.Scan(
			&item.Value, &item.AppliedCount, &item.NegatedCount,
			&firstUS, &latestUS,
		); err != nil {
			return nil, nil, err
		}
		item.FirstSeenAt = microsToTime(firstUS)
		item.LatestActivityAt = microsToTime(latestUS)
		values = append(values, item)
	}
	return values, nil, rows.Err()
}
