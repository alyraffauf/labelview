package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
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

// ListEvents returns one page of label events, newest first by creation time.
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
		if subjectDID := accountDIDFromSubject(query.Subject); subjectDID != "" && s.isDeactivated(subjectDID) {
			if query.BeforeID > 0 {
				return EventPage{}, ErrInvalidCursor
			}
			return EventPage{Events: []Event{}}, nil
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
			filter += ` AND NOT EXISTS (SELECT 1 FROM deactivated_accounts d WHERE d.did = e.subject_did)`
		}
		arguments = []any{labelerID}
	}

	statement := `
		SELECT e.id, e.sequence, e.upstream_sequence, e.batch_position, e.signature, l.did, e.subject_uri,
			e.subject_cid, v.value, e.negated,
			e.created_us, e.expires_us, e.received_us, e.raw_cbor
		FROM label_events e
		JOIN labeler_ids l ON l.id = e.labeler_id
		JOIN label_values v ON v.id = e.value_id
		WHERE ` + filter
	if query.BeforeID > 0 {
		var createdUS int64
		err := s.readDB.QueryRowContext(ctx, `
			SELECT e.created_us FROM label_events e WHERE `+filter+` AND e.id = ?`,
			append(append([]any{}, arguments...), query.BeforeID)...).Scan(&createdUS)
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
		statement += " AND (e.created_us, e.id) " + cmp + " (?, ?)"
		arguments = append(arguments, createdUS, query.BeforeID)
	}
	order := " ORDER BY e.created_us DESC, e.id DESC LIMIT ?"
	if query.Reverse {
		order = " ORDER BY e.created_us ASC, e.id ASC LIMIT ?"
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
	var sequence, expiresUS sql.NullInt64
	var createdUS, receivedUS int64
	err := rows.Scan(&event.ID, &sequence, &event.UpstreamSequence,
		&event.BatchPosition, &event.Signature, &event.LabelerDID, &event.SubjectURI,
		&event.SubjectCID, &event.Value, &event.Negated,
		&createdUS, &expiresUS, &receivedUS, &event.RawCBOR)
	if err != nil {
		return Event{}, err
	}
	if sequence.Valid {
		event.Sequence = sequence.Int64
	}
	event.CreatedAt = microsToTime(createdUS)
	if receivedUS != 0 {
		event.ReceivedAt = microsToTime(receivedUS)
	}
	if expiresUS.Valid {
		value := microsToTime(expiresUS.Int64)
		event.ExpiresAt = &value
	}
	return event, nil
}
