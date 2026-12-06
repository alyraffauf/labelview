package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

// ListServiceEvents returns stored labeler service declaration events in relay
// sequence order. Delete operations carry a nil Record.
func (s *Store) ListServiceEvents(ctx context.Context) ([]ServiceEvent, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT sequence, labeler_did, operation, collection, record, received_at
		FROM service_events ORDER BY sequence`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := []ServiceEvent{}
	for rows.Next() {
		var event ServiceEvent
		var receivedAt string
		if err := rows.Scan(&event.Sequence, &event.LabelerDID, &event.Operation,
			&event.Collection, &event.Record, &receivedAt); err != nil {
			return nil, err
		}
		if event.ReceivedAt, err = decodeTime(receivedAt); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// ListEvents returns one page of a labeler's events, newest first by
// creation time. Ordering and the page cursor use the full-precision
// creation key, so fractional seconds beyond nanoseconds order correctly.
func (s *Store) ListEvents(ctx context.Context, query EventQuery) (EventPage, error) {
	if query.Limit == 0 {
		query.Limit = 50
	}
	if query.Limit < 1 || query.Limit > 200 {
		return EventPage{}, ErrInvalidLimit
	}
	if query.BeforeID < 0 {
		return EventPage{}, ErrInvalidCursor
	}

	var filter string
	var arguments []any
	if query.Subject != "" {
		if subjectDID := accountDIDFromSubject(query.Subject); subjectDID != "" {
			deactivated, err := s.IsAccountDeactivated(ctx, subjectDID)
			if err != nil {
				return EventPage{}, err
			}
			if deactivated {
				if query.BeforeID > 0 {
					return EventPage{}, ErrInvalidCursor
				}
				return EventPage{Events: []Event{}}, nil
			}
		}
		filter = "e.subject_uri = ?"
		arguments = []any{query.Subject}
		if strings.HasPrefix(query.Subject, "did:") {
			filter = "e.subject_uri IN (?, ?)"
			arguments = append(arguments, "at://"+query.Subject+"/app.bsky.actor.profile/self")
		}
		if len(query.LabelerDIDs) > 0 {
			ids := make([]int64, 0, len(query.LabelerDIDs))
			for _, did := range query.LabelerDIDs {
				id, found, err := s.lookupLabelerID(ctx, did)
				if err != nil {
					return EventPage{}, err
				}
				if found {
					ids = append(ids, id)
				}
			}
			if len(ids) == 0 {
				if query.BeforeID > 0 {
					return EventPage{}, ErrInvalidCursor
				}
				return EventPage{Events: []Event{}}, nil
			}
			placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
			filter += " AND e.labeler_id IN (" + placeholders + ")"
			for _, id := range ids {
				arguments = append(arguments, id)
			}
		}
	} else {
		labelerID, found, err := s.lookupLabelerID(ctx, query.LabelerDID)
		if err != nil {
			return EventPage{}, err
		}
		if !found {
			if query.BeforeID > 0 {
				return EventPage{}, ErrInvalidCursor
			}
			return EventPage{Events: []Event{}}, nil
		}
		filter = "e.labeler_id = ?"
		if s.hasDeactivatedAccounts() {
			filter += ` AND NOT EXISTS (
				SELECT 1 FROM deactivated_accounts d
				WHERE d.did = CASE
					WHEN e.subject_uri GLOB 'at://did:*/*'
					THEN substr(e.subject_uri, 6, instr(substr(e.subject_uri, 6), '/') - 1)
					ELSE e.subject_uri
				END
			)`
		}
		arguments = []any{labelerID}
	}
	statement := `
		SELECT e.id, e.sequence, e.upstream_sequence, e.batch_position, e.signature, l.did, e.subject_uri,
			e.subject_cid, e.value, e.negated,
			e.created_sec, e.created_nsec, e.expires_sec, e.expires_nsec,
			e.received_sec, e.received_nsec, e.raw_cbor
		FROM label_events e
		JOIN labeler_ids l ON l.id = e.labeler_id
		WHERE ` + filter
	if query.BeforeID > 0 {
		var createdSec, createdNsec int64
		var createdSub string
		err := s.readDB.QueryRowContext(ctx, `
			SELECT e.created_sec, e.created_nsec, e.created_sub FROM label_events e WHERE `+filter+` AND e.id = ?`,
			append(append([]any{}, arguments...), query.BeforeID)...).Scan(&createdSec, &createdNsec, &createdSub)
		if errors.Is(err, sql.ErrNoRows) {
			return EventPage{}, ErrInvalidCursor
		}
		if err != nil {
			return EventPage{}, err
		}
		cmp := "<"
		if query.Reverse {
			cmp = ">"
		}
		statement += " AND (e.created_sec, e.created_nsec, e.created_sub, e.id) " + cmp + " (?, ?, ?, ?)"
		arguments = append(arguments, createdSec, createdNsec, createdSub, query.BeforeID)
	}
	order := " ORDER BY e.created_sec DESC, e.created_nsec DESC, e.created_sub DESC, e.id DESC LIMIT ?"
	if query.Reverse {
		order = " ORDER BY e.created_sec ASC, e.created_nsec ASC, e.created_sub ASC, e.id ASC LIMIT ?"
	}
	statement += order
	arguments = append(arguments, query.Limit+1)

	rows, err := s.readDB.QueryContext(ctx, statement, arguments...)
	if err != nil {
		return EventPage{}, err
	}
	defer rows.Close()

	page := EventPage{Events: make([]Event, 0, query.Limit)}
	for rows.Next() {
		if len(page.Events) == query.Limit {
			page.NextBeforeID = page.Events[len(page.Events)-1].ID
			break
		}
		event, err := scanEvent(rows)
		if err != nil {
			return EventPage{}, err
		}
		page.Events = append(page.Events, event)
	}
	return page, rows.Err()
}

func scanEvent(rows *sql.Rows) (Event, error) {
	var event Event
	var sequence, expiresSec sql.NullInt64
	var createdSec, createdNsec, expiresNsec, receivedSec, receivedNsec int64
	err := rows.Scan(&event.ID, &sequence, &event.UpstreamSequence,
		&event.BatchPosition, &event.Signature, &event.LabelerDID, &event.SubjectURI,
		&event.SubjectCID, &event.Value, &event.Negated,
		&createdSec, &createdNsec, &expiresSec, &expiresNsec,
		&receivedSec, &receivedNsec, &event.RawCBOR)
	if err != nil {
		return Event{}, err
	}
	if sequence.Valid {
		event.Sequence = sequence.Int64
	}
	event.CreatedAt = time.Unix(createdSec, createdNsec).UTC()
	if receivedSec != 0 || receivedNsec != 0 {
		event.ReceivedAt = time.Unix(receivedSec, receivedNsec).UTC()
	}
	if expiresSec.Valid {
		value := time.Unix(expiresSec.Int64, expiresNsec).UTC()
		event.ExpiresAt = &value
	}
	return event, nil
}
