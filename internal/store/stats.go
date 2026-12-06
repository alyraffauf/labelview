package store

import (
	"context"
	"time"
)

// Stats aggregates lightweight operational and backfill metrics from the
// compact summary tables (relay_state, labelers, origins, labeler_values)
// without scanning label_events.
type Stats struct {
	Relay                  State
	DatabaseBytes          int64
	RegisteredLabelers     int64
	EnabledLabelers        int64
	TotalAppliedEvents     int64
	TotalNegatedEvents     int64
	TotalLabelerValues     int64
	UniqueValueNames       int64
	OriginLabelsApplied    int64
	OriginLabelsDuplicated int64
	OriginRejectedMessages int64
	OriginsByStatus        map[string]int64
	OriginsByHistoryBasis  map[string]int64
	ActiveOrigins          []Origin
	TopLabelers            []LabelerStat
	TopValues              []ValueStat
}

// LabelerStat summarizes mirrored volume for one top labeler.
type LabelerStat struct {
	DID              string
	Endpoint         string
	Status           string
	HistoryBasis     string
	AppliedCount     int64
	NegatedCount     int64
	ValueCount       int64
	LatestActivityAt time.Time
}

// ValueStat summarizes network-wide usage for one label value.
type ValueStat struct {
	Value        string
	AppliedCount int64
	NegatedCount int64
	LabelerCount int64
}

// Stats computes live operational, backfill, and labeler summary metrics.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	relayState, err := s.State(ctx)
	if err != nil {
		return Stats{}, err
	}
	stats := Stats{
		Relay:                 relayState,
		OriginsByStatus:       map[string]int64{},
		OriginsByHistoryBasis: map[string]int64{},
		ActiveOrigins:         []Origin{},
		TopLabelers:           []LabelerStat{},
		TopValues:             []ValueStat{},
	}

	if err := s.readDB.QueryRowContext(ctx, `
		SELECT (SELECT page_count FROM pragma_page_count) * (SELECT page_size FROM pragma_page_size)`).
		Scan(&stats.DatabaseBytes); err != nil {
		return Stats{}, err
	}

	if err := s.readDB.QueryRowContext(ctx, `
		SELECT count(*), coalesce(sum(CASE WHEN enabled != 0 THEN 1 ELSE 0 END), 0)
		FROM labelers`).Scan(&stats.RegisteredLabelers, &stats.EnabledLabelers); err != nil {
		return Stats{}, err
	}

	if err := s.readDB.QueryRowContext(ctx, `
		SELECT
			coalesce(sum(applied_count), 0),
			coalesce(sum(negated_count), 0),
			count(*),
			count(DISTINCT value_id)
		FROM labeler_values`).Scan(
		&stats.TotalAppliedEvents,
		&stats.TotalNegatedEvents,
		&stats.TotalLabelerValues,
		&stats.UniqueValueNames,
	); err != nil {
		return Stats{}, err
	}

	// Aggregate origin backfill status, history basis, and totals from origins (~850 rows).
	statusRows, err := s.readDB.QueryContext(ctx, `
		SELECT
			status,
			CASE
				WHEN earliest_seq IS NULL THEN 'unknown'
				WHEN earliest_seq <= 1 THEN 'start'
				ELSE 'retained'
			END AS basis,
			count(*),
			coalesce(sum(labels_applied), 0),
			coalesce(sum(labels_duplicated), 0),
			coalesce(sum(rejected_messages), 0)
		FROM origins
		GROUP BY status, basis`)
	if err != nil {
		return Stats{}, err
	}
	defer statusRows.Close()
	for statusRows.Next() {
		var status, basis string
		var count, applied, dup, rej int64
		if err := statusRows.Scan(&status, &basis, &count, &applied, &dup, &rej); err != nil {
			return Stats{}, err
		}
		stats.OriginsByStatus[status] += count
		stats.OriginsByHistoryBasis[basis] += count
		stats.OriginLabelsApplied += applied
		stats.OriginLabelsDuplicated += dup
		stats.OriginRejectedMessages += rej
	}
	if err := statusRows.Err(); err != nil {
		return Stats{}, err
	}

	// Currently active backfill origins (ordered by applied count desc, max 50).
	activeRows, err := s.readDB.QueryContext(ctx, originColumns+` WHERE o.status = 'active' ORDER BY o.labels_applied DESC, o.did ASC LIMIT 50`)
	if err != nil {
		return Stats{}, err
	}
	defer activeRows.Close()
	for activeRows.Next() {
		var o Origin
		if err := scanOrigin(activeRows, &o); err != nil {
			return Stats{}, err
		}
		stats.ActiveOrigins = append(stats.ActiveOrigins, o)
	}
	if err := activeRows.Err(); err != nil {
		return Stats{}, err
	}

	// Top labelers by mirrored applied event count.
	topLabelerRows, err := s.readDB.QueryContext(ctx, `
		SELECT
			l.did,
			coalesce(o.endpoint, r.endpoint, ''),
			coalesce(o.status, ''),
			CASE
				WHEN o.earliest_seq IS NULL THEN 'unknown'
				WHEN o.earliest_seq <= 1 THEN 'start'
				ELSE 'retained'
			END,
			v.applied,
			v.negated,
			v.vals,
			v.latest_us
		FROM (
			SELECT
				labeler_id,
				sum(applied_count) AS applied,
				sum(negated_count) AS negated,
				count(*) AS vals,
				max(latest_us) AS latest_us
			FROM labeler_values
			GROUP BY labeler_id
			ORDER BY applied DESC
			LIMIT 15
		) v
		JOIN labeler_ids l ON l.id = v.labeler_id
		LEFT JOIN origins o ON o.did = l.did
		LEFT JOIN labelers r ON r.did = l.did
		ORDER BY v.applied DESC, l.did ASC`)
	if err != nil {
		return Stats{}, err
	}
	defer topLabelerRows.Close()
	for topLabelerRows.Next() {
		var item LabelerStat
		var latestUS int64
		if err := topLabelerRows.Scan(
			&item.DID, &item.Endpoint, &item.Status, &item.HistoryBasis,
			&item.AppliedCount, &item.NegatedCount, &item.ValueCount, &latestUS,
		); err != nil {
			return Stats{}, err
		}
		item.LatestActivityAt = microsToTime(latestUS)
		stats.TopLabelers = append(stats.TopLabelers, item)
	}
	if err := topLabelerRows.Err(); err != nil {
		return Stats{}, err
	}

	// Top label values network-wide.
	topValRows, err := s.readDB.QueryContext(ctx, `
		SELECT v.value, sum(lv.applied_count) AS applied, sum(lv.negated_count) AS negated, count(*) AS labelers
		FROM labeler_values lv
		JOIN label_values v ON v.id = lv.value_id
		GROUP BY lv.value_id
		ORDER BY applied DESC, v.value ASC
		LIMIT 15`)
	if err != nil {
		return Stats{}, err
	}
	defer topValRows.Close()
	for topValRows.Next() {
		var item ValueStat
		if err := topValRows.Scan(&item.Value, &item.AppliedCount, &item.NegatedCount, &item.LabelerCount); err != nil {
			return Stats{}, err
		}
		stats.TopValues = append(stats.TopValues, item)
	}
	return stats, topValRows.Err()
}
