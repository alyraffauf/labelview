package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

func (s *Store) UpsertLabelers(ctx context.Context, labelers []Labeler) error {
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()
	if err := upsertLabelers(ctx, tx, labelers, false); err != nil {
		return err
	}
	return tx.Commit()
}

// ReplaceRegistry atomically applies a complete registry snapshot: rows
// absent from the snapshot are removed and tombstoned so historical stream
// declarations cannot resurrect them, entries listed again clear their
// tombstone, and malformed entries are isolated — their last known good row
// is kept and the raw entry is recorded for audit — so the valid part of the
// snapshot still applies.
func (s *Store) ReplaceRegistry(ctx context.Context, labelers []Labeler, invalid []InvalidRegistryEntry) error {
	tx, done, err := s.beginBackgroundWrite(ctx)
	if err != nil {
		return err
	}
	defer done()
	defer tx.Rollback()

	listed := make(map[string]bool, len(labelers))
	for _, labeler := range labelers {
		listed[labeler.DID] = true
	}
	// DIDs of isolated invalid entries keep their current row: the relay
	// listed them, but the entry itself could not be converted.
	retained := make(map[string]bool, len(invalid))
	for _, entry := range invalid {
		if entry.DID != "" {
			retained[entry.DID] = true
		}
	}

	rows, err := tx.QueryContext(ctx, "SELECT did FROM labelers")
	if err != nil {
		return fmt.Errorf("list stored labelers: %w", err)
	}
	var delist []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			rows.Close()
			return err
		}
		if !listed[did] && !retained[did] {
			delist = append(delist, did)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	now := encodeTime(time.Now())
	for _, did := range delist {
		if _, err := tx.ExecContext(ctx, "DELETE FROM labelers WHERE did = ?", did); err != nil {
			return fmt.Errorf("delist labeler %s: %w", did, err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO delisted_labelers (did, delisted_at) VALUES (?, ?)
			ON CONFLICT (did) DO NOTHING`, did, now); err != nil {
			return fmt.Errorf("tombstone delisted labeler %s: %w", did, err)
		}
	}
	for did := range listed {
		if _, err := tx.ExecContext(ctx, "DELETE FROM delisted_labelers WHERE did = ?", did); err != nil {
			return fmt.Errorf("clear tombstone for relisted labeler %s: %w", did, err)
		}
	}
	if err := upsertLabelers(ctx, tx, labelers, true); err != nil {
		return err
	}
	for _, entry := range invalid {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO rejected_registry_entries (did, reason, raw, detected_at)
			VALUES (?, ?, ?, ?)
			ON CONFLICT (raw) DO NOTHING`,
			entry.DID, entry.Reason, entry.Raw, now); err != nil {
			return fmt.Errorf("record rejected registry entry: %w", err)
		}
	}
	return tx.Commit()
}

// upsertLabelers writes registry rows. When authoritative is set the write is
// unconditional (a complete snapshot wins); otherwise a newer stored
// updated_at protects against out-of-order stream updates.
func upsertLabelers(ctx context.Context, tx *sql.Tx, labelers []Labeler, authoritative bool) error {
	conflict := ""
	if !authoritative {
		conflict = "\n\t\t\tWHERE excluded.updated_at >= labelers.updated_at"
	}
	for _, labeler := range labelers {
		if labeler.DID == "" {
			return errors.New("labeler DID is required")
		}
		decls := labeler.Declarations
		if decls == nil {
			decls = []string{}
		}
		declarations, err := json.Marshal(decls)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO labelers (did, endpoint, source, enabled, created_at, updated_at,
				last_upstream_seq, declarations)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (did) DO UPDATE SET
				endpoint = excluded.endpoint,
				source = excluded.source,
				enabled = excluded.enabled,
				created_at = excluded.created_at,
				updated_at = excluded.updated_at,
				last_upstream_seq = excluded.last_upstream_seq,
				declarations = excluded.declarations`+conflict,
			labeler.DID, labeler.Endpoint, labeler.Source, labeler.Enabled,
			encodeTime(labeler.CreatedAt), encodeTime(labeler.UpdatedAt),
			labeler.LastUpstreamSeq, string(declarations))
		if err != nil {
			return fmt.Errorf("upsert labeler %q: %w", labeler.DID, err)
		}
	}
	return nil
}

// ListDelistedLabelers returns registry tombstones in DID order.
func (s *Store) ListDelistedLabelers(ctx context.Context) ([]Delisted, error) {
	rows, err := s.readDB.QueryContext(ctx, "SELECT did, delisted_at FROM delisted_labelers ORDER BY did")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	delisted := []Delisted{}
	for rows.Next() {
		var entry Delisted
		var delistedAt string
		if err := rows.Scan(&entry.DID, &delistedAt); err != nil {
			return nil, err
		}
		if entry.DelistedAt, err = decodeTime(delistedAt); err != nil {
			return nil, err
		}
		delisted = append(delisted, entry)
	}
	return delisted, rows.Err()
}

// ListRejectedRegistryEntries returns isolated registry entries for audit,
// most recent first.
func (s *Store) ListRejectedRegistryEntries(ctx context.Context) ([]InvalidRegistryEntry, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT did, reason, raw FROM rejected_registry_entries
		WHERE id IN (SELECT max(id) FROM rejected_registry_entries GROUP BY raw)
		ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries := []InvalidRegistryEntry{}
	for rows.Next() {
		var entry InvalidRegistryEntry
		if err := rows.Scan(&entry.DID, &entry.Reason, &entry.Raw); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

// GetLabeler returns one registry entry by DID.
func (s *Store) GetLabeler(ctx context.Context, did string) (Labeler, bool, error) {
	var labeler Labeler
	row := s.readDB.QueryRowContext(ctx, `
		SELECT did, endpoint, source, enabled, created_at, updated_at, last_upstream_seq, declarations
		FROM labelers WHERE did = ?`, did)
	if err := scanLabeler(row, &labeler); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Labeler{}, false, nil
		}
		return Labeler{}, false, err
	}
	return labeler, true, nil
}

// ListLabelers returns one page of labelers in DID order.
func (s *Store) ListLabelers(ctx context.Context, query LabelerQuery) (LabelerPage, error) {
	if query.Limit == 0 {
		query.Limit = defaultLabelerLimit
	}
	if query.Limit < 1 || query.Limit > 200 {
		return LabelerPage{}, ErrInvalidLimit
	}
	statement := `
		SELECT did, endpoint, source, enabled, created_at, updated_at, last_upstream_seq, declarations
		FROM labelers`
	arguments := []any{}
	if query.AfterDID != "" {
		statement += " WHERE did > ?"
		arguments = append(arguments, query.AfterDID)
	}
	statement += " ORDER BY did LIMIT ?"
	arguments = append(arguments, query.Limit+1)

	rows, err := s.readDB.QueryContext(ctx, statement, arguments...)
	if err != nil {
		return LabelerPage{}, err
	}
	defer rows.Close()

	page := LabelerPage{Labelers: []Labeler{}}
	for rows.Next() {
		var labeler Labeler
		if err := scanLabeler(rows, &labeler); err != nil {
			return LabelerPage{}, err
		}
		if len(page.Labelers) == query.Limit {
			page.NextDID = page.Labelers[query.Limit-1].DID
			break
		}
		page.Labelers = append(page.Labelers, labeler)
	}
	return page, rows.Err()
}

func scanLabeler(scanner interface{ Scan(dest ...any) error }, labeler *Labeler) error {
	var createdAt, updatedAt string
	var declarations []byte
	if err := scanner.Scan(&labeler.DID, &labeler.Endpoint, &labeler.Source, &labeler.Enabled,
		&createdAt, &updatedAt, &labeler.LastUpstreamSeq, &declarations); err != nil {
		return err
	}
	if err := json.Unmarshal(declarations, &labeler.Declarations); err != nil {
		return err
	}
	var err error
	if labeler.CreatedAt, err = decodeTime(createdAt); err != nil {
		return err
	}
	labeler.UpdatedAt, err = decodeTime(updatedAt)
	return err
}
