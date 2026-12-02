package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/labelutil"
	"labelview/internal/relay"
	"labelview/internal/store"
)

type gapEnqueuer interface {
	EnqueueUpstreamGap(did string, afterSeq, beforeSeq int64)
}

// upstreamTracker remembers the highest relay-delivered upstream sequence seen
// per labeler DID during this process lifetime so skipped upstream sequences
// can be repaired directly from the labeler's own stream.
type upstreamTracker struct {
	mu   sync.Mutex
	last map[string]int64
}

func newUpstreamTracker() *upstreamTracker {
	return &upstreamTracker{last: make(map[string]int64)}
}

func (t *upstreamTracker) observe(did string, upstreamSeq int64) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	prev := t.last[did]
	if upstreamSeq > prev {
		t.last[did] = upstreamSeq
	}
	return prev
}

// sink adapts the SQLite store to the relay client's Sink contract. Every
// Apply method converts one relay frame into a single store frame so the relay
// cursor advances atomically with the frame's rows.
type sink struct {
	store *store.Store
	// collections is the declaration collection inventory: service
	// declarations in these collections make the declaring DID a backfill
	// origin.
	collections []string
	logger      *slog.Logger
	upstream    *upstreamTracker
	gapRepair   gapEnqueuer
}

func (s sink) observeUpstream(did string, upstreamSeq int64) {
	if did == "" || upstreamSeq <= 0 || s.upstream == nil {
		return
	}
	prev := s.upstream.observe(did, upstreamSeq)
	if prev > 0 && upstreamSeq > prev+1 && s.gapRepair != nil {
		s.gapRepair.EnqueueUpstreamGap(did, prev, upstreamSeq)
	}
}

// Cursor reports the last applied relay sequence. Zero means no frame has been
// applied yet, so the relay client bootstraps from the relay's head.
func (s sink) Cursor(ctx context.Context) (*int64, error) {
	state, err := s.store.State(ctx)
	if err != nil {
		return nil, err
	}
	if state.Cursor == 0 {
		return nil, nil
	}
	cursor := state.Cursor
	return &cursor, nil
}

// ApplyLabels stores a label batch as one frame. The batch's origin DID, the
// upstream sequence, and each label's position in the batch are preserved on
// every event. A deterministically invalid batch is rejected whole — with a
// reason the stream will quarantine alongside the raw bytes — without
// touching the cursor; any other failure is transient and replayed after
// reconnecting.
func (s sink) ApplyLabels(ctx context.Context, batch relay.Labels) error {
	frame, err := convertLabelBatch(batch, time.Now())
	if err != nil {
		return err
	}
	if err := s.store.ApplyFrame(ctx, frame); err != nil {
		return err
	}
	s.observeUpstream(batch.Src, batch.UpstreamSeq)
	return nil
}

// ApplyLabelsBatch converts and applies multiple consecutive relay label
// frames in a single SQLite transaction. Deterministically invalid frames are
// quarantined inline within the same transaction so bursts of malformed frames
// never fall back to per-frame commits.
func (s sink) ApplyLabelsBatch(ctx context.Context, batches []relay.Labels) error {
	if len(batches) == 0 {
		return nil
	}
	now := time.Now()
	frames := make([]store.Frame, len(batches))
	var quarantinedCount int
	var lastQuarantineSeq int64
	var lastQuarantineReason string
	for i, batch := range batches {
		frame, err := convertLabelBatch(batch, now)
		if err != nil {
			var rejected *relay.RejectedFrame
			if errors.As(err, &rejected) {
				frames[i] = store.Frame{
					Sequence:   batch.Seq,
					ReceivedAt: now,
					Gaps:       storageGaps(batch.Gaps),
					Quarantine: &store.Quarantine{
						Sequence:   batch.Seq,
						Reason:     rejected.Reason,
						Raw:        batch.Raw,
						ReceivedAt: now,
					},
				}
				quarantinedCount++
				lastQuarantineSeq = batch.Seq
				lastQuarantineReason = rejected.Reason
				continue
			}
			return err
		}
		frames[i] = frame
	}
	if err := s.store.ApplyFrames(ctx, frames); err != nil {
		return err
	}
	for _, batch := range batches {
		s.observeUpstream(batch.Src, batch.UpstreamSeq)
	}
	if quarantinedCount > 0 && s.logger != nil {
		s.logger.WarnContext(ctx, "quarantined malformed relay frames",
			"count", quarantinedCount, "last_seq", lastQuarantineSeq, "last_reason", lastQuarantineReason)
	}
	return nil
}

func convertLabelBatch(batch relay.Labels, receivedAt time.Time) (store.Frame, error) {
	if batch.RejectReason != "" {
		return store.Frame{}, &relay.RejectedFrame{Reason: batch.RejectReason}
	}
	if _, err := syntax.ParseDID(batch.Src); err != nil {
		return store.Frame{}, &relay.RejectedFrame{Reason: fmt.Sprintf(
			"InvalidBatchDID: batch %d src %q is not a valid DID: %v", batch.Seq, batch.Src, err)}
	}
	if len(batch.RawLabels) != len(batch.Labels) {
		return store.Frame{}, &relay.RejectedFrame{Reason: fmt.Sprintf(
			"MalformedBatch: batch %d decoded %d labels but %d raw encodings",
			batch.Seq, len(batch.Labels), len(batch.RawLabels))}
	}
	frame := store.Frame{
		Sequence: batch.Seq, Gaps: storageGaps(batch.Gaps),
		ReceivedAt: receivedAt,
		Events:     make([]store.Event, len(batch.Labels)),
	}
	for position, label := range batch.Labels {
		event, reason := labelutil.Convert(batch.Src, position, batch.UpstreamSeq, label, batch.RawLabels[position])
		if reason != "" {
			return store.Frame{}, &relay.RejectedFrame{Reason: reason}
		}
		frame.Events[position] = event
	}
	return frame, nil
}

// ApplyService stores a labeler service declaration event and its raw CBOR
// record atomically with the cursor, and records the declaring DID as a
// backfill origin in the same transaction when the operation is create or
// update and the declaration's collection is in the inventory.
func (s sink) ApplyService(ctx context.Context, frame relay.Service) error {
	if frame.RejectReason != "" {
		return &relay.RejectedFrame{Reason: frame.RejectReason}
	}
	if _, err := syntax.ParseDID(frame.Src); err != nil {
		return &relay.RejectedFrame{Reason: fmt.Sprintf(
			"InvalidServiceDID: service frame %d src %q is not a valid DID: %v", frame.Seq, frame.Src, err)}
	}
	discover := (frame.Op == "create" || frame.Op == "update") && s.declaresBackfillOrigin(frame.Collection)
	return s.store.ApplyFrame(ctx, store.Frame{
		Sequence: frame.Seq, Gaps: storageGaps(frame.Gaps),
		ReceivedAt: time.Now(),
		Service: &store.Service{
			LabelerDID:     frame.Src,
			Operation:      frame.Op,
			Collection:     frame.Collection,
			Record:         frame.Record,
			DiscoverOrigin: discover,
		},
	})
}

func (s sink) declaresBackfillOrigin(collection string) bool {
	return slices.Contains(s.collections, collection)
}

// Quarantine durably records a deterministically rejected frame so the relay
// stream can continue past it without losing the raw bytes or the reason.
func (s sink) Quarantine(ctx context.Context, quarantined relay.Quarantined) error {
	return s.store.QuarantineFrame(ctx, store.Quarantine{
		Sequence:   quarantined.Seq,
		Reason:     quarantined.Reason,
		Raw:        quarantined.Raw,
		ReceivedAt: time.Now(),
		Gaps:       storageGaps(quarantined.Gaps),
	})
}

func storageGaps(gaps []relay.Gap) []store.Gap {
	var result []store.Gap
	for _, gap := range gaps {
		result = append(result, store.Gap{FromSequence: gap.After, ToSequence: gap.Before, Reason: gap.Reason, DetectedAt: time.Now()})
	}
	return result
}

// ReplaceRegistry converts a complete relay registry snapshot and applies it
// atomically. Malformed entries are isolated — bad optional fields are
// dropped, undecodable entries are recorded raw with a reason — so the valid
// majority of a snapshot always lands. Registry entries become backfill
// origins.
func (s sink) ReplaceRegistry(ctx context.Context, snapshot relay.RegistrySnapshot) error {
	labelers := make([]store.Labeler, 0, len(snapshot.Entries))
	var invalid []store.InvalidRegistryEntry
	for _, entry := range snapshot.Entries {
		labeler, err := convertLabeler(entry.Labeler, s.logger)
		if err != nil {
			invalid = append(invalid, store.InvalidRegistryEntry{
				DID: entry.DID, Reason: err.Error(), Raw: entry.Raw,
			})
			continue
		}
		labelers = append(labelers, labeler)
	}
	for _, entry := range snapshot.Invalid {
		invalid = append(invalid, store.InvalidRegistryEntry{
			DID: entry.DID, Reason: entry.Reason, Raw: entry.Raw,
		})
	}
	if len(invalid) > 0 {
		s.log("isolated malformed registry entries", "count", len(invalid))
	}
	if err := s.store.ReplaceRegistry(ctx, labelers, invalid); err != nil {
		return err
	}
	origins := make([]store.Origin, 0, len(labelers))
	for _, labeler := range labelers {
		origins = append(origins, store.Origin{DID: labeler.DID, Endpoint: labeler.Endpoint})
	}
	return s.store.UpsertOrigins(ctx, origins)
}

func convertLabeler(entry relay.Labeler, logger *slog.Logger) (store.Labeler, error) {
	if _, err := syntax.ParseDID(entry.DID); err != nil {
		return store.Labeler{}, fmt.Errorf("registry entry DID %q is invalid: %w", entry.DID, err)
	}
	labeler := store.Labeler{
		DID:             entry.DID,
		Endpoint:        entry.Endpoint,
		Source:          entry.Source,
		Enabled:         entry.Enabled,
		LastUpstreamSeq: entry.LastUpstreamSeq,
		Declarations:    entry.Declarations,
	}
	var err error
	if labeler.CreatedAt, err = parseOptionalTimestamp(entry.CreatedAt); err != nil {
		logField(logger, entry.DID, "createdAt", entry.CreatedAt, err)
		labeler.CreatedAt = time.Time{}
	}
	if labeler.UpdatedAt, err = parseOptionalTimestamp(entry.UpdatedAt); err != nil {
		logField(logger, entry.DID, "updatedAt", entry.UpdatedAt, err)
		labeler.UpdatedAt = time.Time{}
	}
	return labeler, nil
}

func logField(logger *slog.Logger, did, field, value string, err error) {
	if logger == nil {
		return
	}
	logger.Warn("isolated malformed registry field",
		"did", did, "field", field, "value", value, "error", err)
}

func (s sink) log(message string, args ...any) {
	if s.logger == nil {
		return
	}
	s.logger.Warn(message, args...)
}

// parseTimestamp accepts the RFC 3339 timestamps the relay emits.
func parseTimestamp(value string) (time.Time, error) {
	timestamp, _, err := labelutil.ParseTimestamp(value)
	return timestamp, err
}

// parseOptionalTimestamp treats an absent timestamp as zero and isolates a
// malformed one: the live registry omits updatedAt for many labelers.
func parseOptionalTimestamp(value string) (time.Time, error) {
	if strings.TrimSpace(value) == "" {
		return time.Time{}, nil
	}
	return parseTimestamp(value)
}
