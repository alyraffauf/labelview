package store

import (
	"context"
	"database/sql"
	"strings"
	"time"
)

// IndexedRecord is a labeled AT Protocol record across any collection.
// URI, DID, Collection, Rkey, and LatestLabelAt are available immediately on
// label ingest; CID, CreatedAt, and Deleted are enriched asynchronously via
// Slingshot.
type IndexedRecord struct {
	ID            int64  `json:"-"`
	URI           string `json:"uri"`
	DID           string `json:"did"`
	Collection    string `json:"collection"`
	Rkey          string `json:"rkey"`
	CID           string `json:"cid,omitempty"`
	CreatedAt     string `json:"createdAt,omitempty"`
	LatestLabelAt string `json:"latestLabelAt"`
	Deleted       bool   `json:"deleted,omitempty"`
	SortKey       string `json:"-"`
}

// RecordPosition identifies one row in a paginated labeled-records listing.
type RecordPosition struct {
	SortKey string `json:"sort"`
	ID      int64  `json:"id"`
}

// RecordQuery selects a page of labeled records belonging to one repo DID.
type RecordQuery struct {
	DID            string
	Collection     string
	IncludeDeleted bool
	Reverse        bool
	Before         RecordPosition
	Limit          int
}

// CollectionCount reports how many labeled records a repo has in one collection.
type CollectionCount struct {
	Collection string `json:"collection"`
	Count      int64  `json:"count"`
}

// RecordLookupStatus classifies a Slingshot record lookup result.
type RecordLookupStatus int

const (
	// RecordLookupTransient preserves existing metadata and reschedules lookup.
	RecordLookupTransient RecordLookupStatus = iota
	// RecordLookupLive records the live CID and optional CreatedAt/SortKey.
	RecordLookupLive
	// RecordLookupDeleted marks the record as confirmed deleted/missing.
	RecordLookupDeleted
)

// RecordLookupResult is one record metadata lookup outcome for batch persistence.
type RecordLookupResult struct {
	URI       string
	Status    RecordLookupStatus
	CID       string
	CreatedAt string
	SortKey   string
	Next      time.Time
}

// ParseRecordURI splits a DID-addressed AT-URI at://<did>/<collection>/<rkey>
// into its three segments. Returns ok=false for non-record or non-DID URIs.
func ParseRecordURI(uri string) (did, collection, rkey string, ok bool) {
	if !strings.HasPrefix(uri, "at://did:") {
		return "", "", "", false
	}
	rest := uri[len("at://"):]
	did, rest, ok = strings.Cut(rest, "/")
	if !ok || did == "" {
		return "", "", "", false
	}
	collection, rkey, ok = strings.Cut(rest, "/")
	if !ok || collection == "" || rkey == "" {
		return "", "", "", false
	}
	return did, collection, rkey, true
}

func formatRFC3339UTC(key string) string {
	if key == "" {
		return ""
	}
	if strings.HasSuffix(key, "Z") {
		return key
	}
	return key + "Z"
}

// ListLabeledRecords pages distinct labeled records for one repo DID across
// all collections (or one collection when query.Collection is set).
func (s *Store) ListLabeledRecords(ctx context.Context, query RecordQuery) ([]IndexedRecord, *RecordPosition, error) {
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 200 {
		return nil, nil, ErrInvalidLimit
	}
	deactivated, err := s.IsAccountDeactivated(ctx, query.DID)
	if err != nil {
		return nil, nil, err
	}
	if deactivated {
		return []IndexedRecord{}, nil, nil
	}
	statement := `SELECT
			r.id, r.uri, r.repo, c.nsid, r.cid,
			r.created_sec, r.created_nsec, r.created_sub,
			r.latest_sec, r.latest_nsec, r.latest_sub,
			r.sort_sec, r.sort_nsec, r.sort_sub,
			r.deleted
		FROM labeled_records r
		JOIN record_collections c ON c.id = r.collection_id
		WHERE r.repo = ?`
	args := []any{query.DID}
	if query.Collection != "" {
		collectionID, found, err := s.lookupCollectionID(ctx, query.Collection)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			return []IndexedRecord{}, nil, nil
		}
		statement += " AND r.collection_id = ?"
		args = append(args, collectionID)
	}
	if !query.IncludeDeleted {
		statement += " AND r.deleted = 0"
	}
	// When the live CID is known (and not deleted), require at least one label
	// targeting either the record URI generically or the live CID specifically.
	// Unresolved records (cid = '') remain visible immediately with zero lag.
	statement += ` AND (
		r.deleted = 1
		OR r.cid = ''
		OR EXISTS (SELECT 1 FROM label_events
			WHERE subject_uri = r.uri AND subject_cid IN ('', r.cid))
	)`
	if query.Before.ID > 0 {
		sec, nsec, sub, ok := parseCreationKey(query.Before.SortKey)
		if !ok {
			return nil, nil, ErrInvalidCursor
		}
		cmp := "<"
		if query.Reverse {
			cmp = ">"
		}
		statement += " AND (r.sort_sec, r.sort_nsec, r.sort_sub, r.id) " + cmp + " (?, ?, ?, ?)"
		args = append(args, sec, nsec, sub, query.Before.ID)
	}
	order := " ORDER BY r.sort_sec DESC, r.sort_nsec DESC, r.sort_sub DESC, r.id DESC LIMIT ?"
	if query.Reverse {
		order = " ORDER BY r.sort_sec ASC, r.sort_nsec ASC, r.sort_sub ASC, r.id ASC LIMIT ?"
	}
	rows, err := s.readDB.QueryContext(ctx, statement+order, append(args, query.Limit+1)...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	records := []IndexedRecord{}
	for rows.Next() {
		if len(records) == query.Limit {
			last := records[query.Limit-1]
			return records, &RecordPosition{SortKey: last.SortKey, ID: last.ID}, nil
		}
		var (
			rec                   IndexedRecord
			createdSec            sql.NullInt64
			createdNsec           int64
			createdSub            string
			latestSec, latestNsec int64
			latestSub             string
			sortSec, sortNsec     int64
			sortSub               string
			deletedInt            int
		)
		if err := rows.Scan(
			&rec.ID, &rec.URI, &rec.DID, &rec.Collection, &rec.CID,
			&createdSec, &createdNsec, &createdSub,
			&latestSec, &latestNsec, &latestSub,
			&sortSec, &sortNsec, &sortSub,
			&deletedInt,
		); err != nil {
			return nil, nil, err
		}
		_, _, rec.Rkey, _ = ParseRecordURI(rec.URI)
		if createdSec.Valid {
			rec.CreatedAt = formatRFC3339UTC(formatCreationKey(createdSec.Int64, createdNsec, createdSub))
		}
		rec.LatestLabelAt = formatRFC3339UTC(formatCreationKey(latestSec, latestNsec, latestSub))
		rec.SortKey = formatCreationKey(sortSec, sortNsec, sortSub)
		rec.Deleted = deletedInt != 0
		records = append(records, rec)
	}
	return records, nil, rows.Err()
}

// ListRepoCollections returns per-collection counts of labeled records for one
// repo DID, ordered by collection NSID.
func (s *Store) ListRepoCollections(ctx context.Context, did string, includeDeleted bool) ([]CollectionCount, error) {
	deactivated, err := s.IsAccountDeactivated(ctx, did)
	if err != nil {
		return nil, err
	}
	if deactivated {
		return []CollectionCount{}, nil
	}
	statement := `SELECT c.nsid, count(*)
		FROM labeled_records r
		JOIN record_collections c ON c.id = r.collection_id
		WHERE r.repo = ?`
	if !includeDeleted {
		statement += " AND r.deleted = 0"
	}
	statement += ` AND (
		r.deleted = 1
		OR r.cid = ''
		OR EXISTS (SELECT 1 FROM label_events
			WHERE subject_uri = r.uri AND subject_cid IN ('', r.cid))
	)
		GROUP BY c.nsid
		ORDER BY c.nsid`
	rows, err := s.readDB.QueryContext(ctx, statement, did)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	counts := []CollectionCount{}
	for rows.Next() {
		var c CollectionCount
		if err := rows.Scan(&c.Collection, &c.Count); err != nil {
			return nil, err
		}
		counts = append(counts, c)
	}
	return counts, rows.Err()
}

// DueRecords returns up to limit record URIs due for Slingshot enrichment.
// Deactivated accounts have their next_lookup parked at parkedLookup so they
// never block the head of labeled_records_lookup.
func (s *Store) DueRecords(ctx context.Context, now time.Time, limit int) ([]string, error) {
	rows, err := s.readDB.QueryContext(ctx,
		`SELECT uri FROM labeled_records
		WHERE next_lookup <= ?
		ORDER BY next_lookup, id LIMIT ?`,
		now.Unix(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var uris []string
	for rows.Next() {
		var uri string
		if err := rows.Scan(&uri); err != nil {
			return nil, err
		}
		uris = append(uris, uri)
	}
	return uris, rows.Err()
}

// SaveRecordLookups persists a batch of Slingshot record lookup outcomes in
// one SQLite transaction.
func (s *Store) SaveRecordLookups(ctx context.Context, results []RecordLookupResult) error {
	if len(results) == 0 {
		return nil
	}
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()
	for _, r := range results {
		nextLookup := r.Next.Unix()
		if repo, _, _, ok := ParseRecordURI(r.URI); ok && s.isDeactivated(repo) {
			nextLookup = parkedLookup
		}
		switch r.Status {
		case RecordLookupTransient:
			if _, err := tx.ExecContext(ctx,
				"UPDATE labeled_records SET next_lookup = ? WHERE uri = ?",
				nextLookup, r.URI); err != nil {
				return err
			}
		case RecordLookupDeleted:
			if _, err := tx.ExecContext(ctx,
				"UPDATE labeled_records SET cid = '', deleted = 1, next_lookup = ? WHERE uri = ?",
				nextLookup, r.URI); err != nil {
				return err
			}
		case RecordLookupLive:
			var createdSecArg any
			var createdNsec int64
			var createdSub string
			if sec, nsec, sub, ok := parseCreationKey(r.CreatedAt); ok {
				createdSecArg = sec
				createdNsec = nsec
				createdSub = sub
			}
			sortKey := r.SortKey
			if sortKey == "" {
				sortKey = r.CreatedAt
			}
			var sortSecArg any
			var sortNsec int64
			var sortSub string
			if sec, nsec, sub, ok := parseCreationKey(sortKey); ok {
				sortSecArg = sec
				sortNsec = nsec
				sortSub = sub
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE labeled_records
				SET cid = ?,
					created_sec = ?,
					created_nsec = ?,
					created_sub = ?,
					sort_sec = coalesce(?, latest_sec),
					sort_nsec = CASE WHEN ? IS NOT NULL THEN ? ELSE latest_nsec END,
					sort_sub = CASE WHEN ? IS NOT NULL THEN ? ELSE latest_sub END,
					deleted = 0,
					next_lookup = ?
				WHERE uri = ?`,
				r.CID,
				createdSecArg, createdNsec, createdSub,
				sortSecArg,
				sortSecArg, sortNsec,
				sortSecArg, sortSub,
				nextLookup, r.URI); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// RequeueRecords marks labeled records (all, or for one repo DID) as due now
// for Slingshot enrichment while leaving deactivated accounts parked.
func (s *Store) RequeueRecords(ctx context.Context, repo string) (int64, error) {
	if repo != "" && s.isDeactivated(repo) {
		return 0, nil
	}
	statement := "UPDATE labeled_records SET next_lookup = 0"
	var args []any
	if repo != "" {
		statement += " WHERE repo = ?"
		args = append(args, repo)
	} else if s.hasDeactivatedAccounts() {
		statement += " WHERE next_lookup != ?"
		args = append(args, parkedLookup)
	}
	result, err := s.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
