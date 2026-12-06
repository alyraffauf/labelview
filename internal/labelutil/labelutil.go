// Package labelutil converts decoded atproto labels into stored events with
// one shared validation rule set: the label's signed src must match the DID
// of the stream that carried it, required fields must be present, and
// timestamps must parse. Both the sequenced relay mirror and the per-labeler
// backfill use it, so a label is indexed identically whichever channel
// delivered it. Signatures themselves are never validated.
package labelutil

import (
	"fmt"
	"time"

	"github.com/bluesky-social/indigo/api/atproto"

	"labelview/internal/store"
)

// ParseTimestamp parses an RFC 3339 timestamp into a UTC time.Time, safely
// truncating any fractional seconds longer than 9 digits.
func ParseTimestamp(value string) (time.Time, error) {
	// RFC 3339 date-times through the seconds occupy 19 characters; an
	// optional fraction follows at position 19.
	normalized := value
	if len(value) > 19 && value[19] == '.' {
		end := 20
		for end < len(value) && isDigit(value[end]) {
			end++
		}
		if end-20 > 9 {
			normalized = value[:19] + "." + value[20:29] + value[end:]
		}
	}
	instant, err := time.Parse(time.RFC3339, normalized)
	if err != nil {
		return time.Time{}, err
	}
	return instant.UTC(), nil
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

// Convert turns one decoded label into a store event attributed to originDID,
// the DID of the stream that carried it. The label's own src must match that
// DID; a non-empty reason marks the label as deterministically invalid and
// callers must reject the carrying frame or message.
func Convert(originDID string, position int, upstreamSeq int64, label *atproto.LabelDefs_Label, raw []byte) (store.Event, string) {
	if label.Src != originDID {
		return store.Event{}, fmt.Sprintf(
			"LabelSrcMismatch: label %d claims src %q but its stream originated from %q",
			position, label.Src, originDID)
	}
	if label.Uri == "" {
		return store.Event{}, fmt.Sprintf("MissingRequiredField: label %d has no subject uri", position)
	}
	if label.Val == "" {
		return store.Event{}, fmt.Sprintf("MissingRequiredField: label %d has no value", position)
	}
	if label.Cts == "" {
		return store.Event{}, fmt.Sprintf("MissingRequiredField: label %d has no creation timestamp", position)
	}
	createdAt, err := ParseTimestamp(label.Cts)
	if err != nil {
		return store.Event{}, fmt.Sprintf("MalformedTimestamp: label %d has a malformed creation timestamp %q: %v",
			position, label.Cts, err)
	}
	event := store.Event{
		UpstreamSequence: upstreamSeq,
		BatchPosition:    position,
		LabelerDID:       originDID,
		SubjectURI:       label.Uri,
		SubjectCID:       derefString(label.Cid),
		Value:            label.Val,
		Negated:          label.Neg != nil && *label.Neg,
		CreatedAt:        createdAt,
		Signature:        label.Sig,
		RawCBOR:          raw,
	}
	if label.Exp != nil && *label.Exp != "" {
		expiresAt, err := ParseTimestamp(*label.Exp)
		if err != nil {
			return store.Event{}, fmt.Sprintf("MalformedExpiry: label %d has a malformed expiry %q: %v",
				position, *label.Exp, err)
		}
		event.ExpiresAt = &expiresAt
	}
	return event, ""
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
