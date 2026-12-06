package store

import (
	"context"
	"strings"
	"time"
)

// TargetKind discriminates account targets from record targets in pagination
// cursors so exact timestamp ties across the two branches order stably.
const (
	TargetKindRecord  = 0
	TargetKindAccount = 1
)

// ActiveTarget identifies an active labeled account DID or a specific record
// AT-URI (with optional version CID).
type ActiveTarget struct {
	Subject          string    `json:"subject"`
	SubjectCID       string    `json:"subjectCid,omitempty"`
	LatestActivityAt time.Time `json:"latestActivityAt"`
}

// TargetPosition identifies one row in a paginated active-targets listing.
type TargetPosition struct {
	Sec  int64  `json:"sec"`
	Nsec int64  `json:"nsec,omitempty"`
	Sub  string `json:"sub,omitempty"`
	Kind int    `json:"kind,omitempty"`
	ID   int64  `json:"id"`
}

// TargetQuery selects a page of active targets labeled by one issuer with an
// exact label value.
type TargetQuery struct {
	LabelerDID string
	Value      string
	// IncludeAccounts includes combined DID and app.bsky.actor.profile/self targets.
	IncludeAccounts bool
	// IncludeRecords includes non-profile record AT-URI targets.
	IncludeRecords bool
	// Collections optionally restricts record targets to specific collection NSIDs.
	// Empty includes all non-profile collections when IncludeRecords is true.
	Collections []string
	Before      TargetPosition
	Limit       int
	// Now overrides the clock used for expiry checks when non-zero (for tests).
	Now time.Time
}

type targetCandidate struct {
	target ActiveTarget
	pos    TargetPosition
}

func targetCandidateAfter(a, b TargetPosition) bool {
	if a.Sec != b.Sec {
		return a.Sec > b.Sec
	}
	if a.Nsec != b.Nsec {
		return a.Nsec > b.Nsec
	}
	if a.Sub != b.Sub {
		return a.Sub > b.Sub
	}
	if a.Kind != b.Kind {
		return a.Kind > b.Kind
	}
	return a.ID > b.ID
}

// ListActiveTargets pages active targets (accounts and/or records across any
// AT Protocol collection) for one (labeler, value) pair, newest activity first.
// Each enabled branch runs a bounded index scan (LIMIT limit+1) and the two
// sorted streams are merged in Go, keeping every page O(log N + limit).
func (s *Store) ListActiveTargets(ctx context.Context, query TargetQuery) ([]ActiveTarget, *TargetPosition, error) {
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 200 {
		return nil, nil, ErrInvalidLimit
	}
	if !query.IncludeAccounts && !query.IncludeRecords {
		query.IncludeAccounts = true
		query.IncludeRecords = true
	}
	issuer, found, err := s.lookupLabelerID(ctx, query.LabelerDID)
	if err != nil || !found {
		return []ActiveTarget{}, nil, err
	}

	now := query.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowSec, nowNsec := now.Unix(), int64(now.Nanosecond())
	fetchLimit := query.Limit + 1

	var accounts []targetCandidate
	if query.IncludeAccounts {
		accounts, err = s.listActiveAccountTargets(ctx, issuer, query.Value, nowSec, nowNsec, query.Before, fetchLimit)
		if err != nil {
			return nil, nil, err
		}
	}

	var records []targetCandidate
	if query.IncludeRecords {
		records, err = s.listActiveRecordTargets(ctx, issuer, query.Value, query.Collections, nowSec, nowNsec, query.Before, fetchLimit)
		if err != nil {
			return nil, nil, err
		}
	}

	// Merge the two descending sorted slices and return at most query.Limit rows.
	items := make([]ActiveTarget, 0, query.Limit)
	var lastPos TargetPosition
	ai, ri := 0, 0
	for ai < len(accounts) || ri < len(records) {
		var next targetCandidate
		switch {
		case ai >= len(accounts):
			next = records[ri]
			ri++
		case ri >= len(records):
			next = accounts[ai]
			ai++
		case targetCandidateAfter(accounts[ai].pos, records[ri].pos):
			next = accounts[ai]
			ai++
		default:
			next = records[ri]
			ri++
		}
		if len(items) == query.Limit {
			pos := lastPos
			return items, &pos, nil
		}
		items = append(items, next.target)
		lastPos = next.pos
	}
	return items, nil, nil
}

// Choose the newest still-applicable application. The newest historical event
// can instead be a removal on the other subject. Each branch uses its own
// application-time index so the returned timestamp is also the pagination key.
const activeAccountTargetQuery = `WITH states AS NOT MATERIALIZED (
	SELECT *,
		(did_until_sec, did_until_nsec) > (?3, ?4) AS did_active,
		(profile_until_sec, profile_until_nsec) > (?3, ?4) AND EXISTS (
			SELECT 1 FROM label_events e JOIN labeled_records r ON r.uri = e.subject_uri
			WHERE e.id = account_label_state.profile_event_id AND r.deleted = 0
			  AND (e.subject_cid = '' OR r.cid = e.subject_cid)
		) AS profile_active
	FROM account_label_state WHERE labeler_id = ?1 AND value_id = ?2
	  AND NOT EXISTS (SELECT 1 FROM deactivated_accounts d WHERE d.did = account_label_state.account_did)
)
SELECT account_did, latest_sec, latest_nsec, latest_sub, id FROM (
	SELECT account_did, did_sec AS latest_sec, did_nsec AS latest_nsec, did_sub AS latest_sub, id
	FROM states WHERE did_until_sec IS NOT NULL AND did_active
	  AND (profile_active IS NOT TRUE OR (did_sec, did_nsec, did_sub) >= (profile_sec, profile_nsec, profile_sub))
	UNION ALL
	SELECT account_did, profile_sec, profile_nsec, profile_sub, id
	FROM states WHERE profile_until_sec IS NOT NULL AND profile_active
	  AND (did_active IS NOT TRUE OR (profile_sec, profile_nsec, profile_sub) > (did_sec, did_nsec, did_sub))
) WHERE 1=1`

const activeAccountTargetQueryUnfiltered = `WITH states AS NOT MATERIALIZED (
	SELECT *,
		(did_until_sec, did_until_nsec) > (?3, ?4) AS did_active,
		(profile_until_sec, profile_until_nsec) > (?3, ?4) AND EXISTS (
			SELECT 1 FROM label_events e JOIN labeled_records r ON r.uri = e.subject_uri
			WHERE e.id = account_label_state.profile_event_id AND r.deleted = 0
			  AND (e.subject_cid = '' OR r.cid = e.subject_cid)
		) AS profile_active
	FROM account_label_state WHERE labeler_id = ?1 AND value_id = ?2
)
SELECT account_did, latest_sec, latest_nsec, latest_sub, id FROM (
	SELECT account_did, did_sec AS latest_sec, did_nsec AS latest_nsec, did_sub AS latest_sub, id
	FROM states WHERE did_until_sec IS NOT NULL AND did_active
	  AND (profile_active IS NOT TRUE OR (did_sec, did_nsec, did_sub) >= (profile_sec, profile_nsec, profile_sub))
	UNION ALL
	SELECT account_did, profile_sec, profile_nsec, profile_sub, id
	FROM states WHERE profile_until_sec IS NOT NULL AND profile_active
	  AND (did_active IS NOT TRUE OR (profile_sec, profile_nsec, profile_sub) > (did_sec, did_nsec, did_sub))
) WHERE 1=1`

func (s *Store) listActiveAccountTargets(
	ctx context.Context,
	issuer int64,
	value string,
	nowSec, nowNsec int64,
	before TargetPosition,
	limit int,
) ([]targetCandidate, error) {
	valueID, found, err := s.lookupValueID(ctx, value)
	if err != nil || !found {
		return nil, err
	}
	stmt := activeAccountTargetQuery
	if !s.hasDeactivatedAccounts() {
		stmt = activeAccountTargetQueryUnfiltered
	}
	args := []any{issuer, valueID, nowSec, nowNsec}
	if before.ID > 0 {
		if before.Kind == TargetKindAccount {
			stmt += " AND (latest_sec, latest_nsec, latest_sub, id) < (?, ?, ?, ?)"
			args = append(args, before.Sec, before.Nsec, before.Sub, before.ID)
		} else {
			// On exact timestamp ties, accounts (kind=1) sort before records (kind=0),
			// so a record cursor has already passed all accounts at before.(Sec,Nsec,Sub).
			stmt += " AND (latest_sec, latest_nsec, latest_sub) < (?, ?, ?)"
			args = append(args, before.Sec, before.Nsec, before.Sub)
		}
	}
	stmt += " ORDER BY latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.readDB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]targetCandidate, 0, limit)
	for rows.Next() {
		var did, sub string
		var sec, nsec, id int64
		if err := rows.Scan(&did, &sec, &nsec, &sub, &id); err != nil {
			return nil, err
		}
		out = append(out, targetCandidate{
			target: ActiveTarget{
				Subject:          did,
				LatestActivityAt: time.Unix(sec, nsec).UTC(),
			},
			pos: TargetPosition{
				Sec:  sec,
				Nsec: nsec,
				Sub:  sub,
				Kind: TargetKindAccount,
				ID:   id,
			},
		})
	}
	return out, rows.Err()
}

func (s *Store) listActiveRecordTargets(
	ctx context.Context,
	issuer int64,
	value string,
	collections []string,
	nowSec, nowNsec int64,
	before TargetPosition,
	limit int,
) ([]targetCandidate, error) {
	stmt := `SELECT e.subject_uri, e.subject_cid, e.created_sec, e.created_nsec, e.created_sub, e.id
		FROM label_events e INDEXED BY label_events_record_applications
		WHERE e.labeler_id = ? AND e.value = ?
		  AND e.negated = 0
		  AND e.subject_uri GLOB 'at://*/*/*'
		  AND e.subject_uri NOT GLOB 'at://*/app.bsky.actor.profile/self'
		  AND e.subject_uri GLOB 'at://?*/?*/?*'
		  AND e.subject_uri NOT GLOB 'at://*/*/*/*'
		  AND instr(e.subject_uri, '#') = 0
		  AND instr(e.subject_uri, '?') = 0
		  AND (e.expires_sec IS NULL OR e.expires_sec > ? OR (e.expires_sec = ? AND e.expires_nsec > ?))`
	if s.hasDeactivatedAccounts() {
		stmt += ` AND NOT EXISTS (
			SELECT 1 FROM deactivated_accounts d
			WHERE d.did = substr(e.subject_uri, 6, instr(substr(e.subject_uri, 6), '/') - 1)
		  )`
	}
	args := []any{issuer, value, nowSec, nowSec, nowNsec}

	if len(collections) > 0 {
		clauses := make([]string, len(collections))
		for i, col := range collections {
			clauses[i] = "e.subject_uri GLOB ?"
			args = append(args, "at://*/"+col+"/*")
		}
		stmt += " AND (" + strings.Join(clauses, " OR ") + ")"
	}
	if before.ID > 0 {
		if before.Kind == TargetKindRecord {
			stmt += " AND (e.created_sec, e.created_nsec, e.created_sub, e.id) < (?, ?, ?, ?)"
			args = append(args, before.Sec, before.Nsec, before.Sub, before.ID)
		} else {
			// Accounts (kind=1) sort before records (kind=0) on exact timestamp ties,
			// so records at before.(Sec,Nsec,Sub) still come after an account cursor.
			stmt += " AND (e.created_sec, e.created_nsec, e.created_sub) <= (?, ?, ?)"
			args = append(args, before.Sec, before.Nsec, before.Sub)
		}
	}
	stmt += ` AND NOT EXISTS (
			SELECT 1 FROM label_events newer INDEXED BY label_events_subject_created
			WHERE newer.subject_uri = e.subject_uri
			  AND newer.created_sec >= e.created_sec
			  AND newer.labeler_id = e.labeler_id
			  AND newer.value = e.value
			  AND newer.subject_cid = e.subject_cid
			  AND (newer.created_sec, newer.created_nsec, newer.created_sub, newer.upstream_sequence, newer.batch_position, newer.id)
			    > (e.created_sec, e.created_nsec, e.created_sub, e.upstream_sequence, e.batch_position, e.id)
		)
		ORDER BY e.created_sec DESC, e.created_nsec DESC, e.created_sub DESC, e.id DESC
		LIMIT ?`
	args = append(args, limit)

	rows, err := s.readDB.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]targetCandidate, 0, limit)
	for rows.Next() {
		var uri, cid, sub string
		var sec, nsec, id int64
		if err := rows.Scan(&uri, &cid, &sec, &nsec, &sub, &id); err != nil {
			return nil, err
		}
		out = append(out, targetCandidate{
			target: ActiveTarget{
				Subject:          uri,
				SubjectCID:       cid,
				LatestActivityAt: time.Unix(sec, nsec).UTC(),
			},
			pos: TargetPosition{
				Sec:  sec,
				Nsec: nsec,
				Sub:  sub,
				Kind: TargetKindRecord,
				ID:   id,
			},
		})
	}
	return out, rows.Err()
}
