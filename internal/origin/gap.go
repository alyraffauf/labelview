package origin

import (
	"context"
	"errors"
	"fmt"
	"time"

	"labelview/internal/labelutil"
	"labelview/internal/store"
)

const (
	// maxUpstreamGapSpan caps the largest missing sequence range we will probe
	// directly on an origin stream, ignoring timestamp-sequenced labelers and
	// major resets.
	maxUpstreamGapSpan = 500
	// gapQueueCapacity bounds pending real-time gap repair requests so the
	// live relay stream never blocks on origin repairs.
	gapQueueCapacity = 256
	// gapRepairWorkers bounds concurrent direct origin gap-repair connections.
	gapRepairWorkers = 2
	// gapRepairTimeout bounds one direct gap-repair visit end-to-end.
	gapRepairTimeout = 15 * time.Second
	// gapRepairIdleTimeout stops a gap-repair visit quickly if the origin goes
	// silent before reaching beforeSeq.
	gapRepairIdleTimeout = 3 * time.Second
	// gapSparseCooldownBase and gapSparseCooldownMax rate-limit gap probes for
	// labelers whose sequence numbers are legitimately non-contiguous or whose
	// endpoints are temporarily unreachable.
	gapSparseCooldownBase = 5 * time.Minute
	gapSparseCooldownMax  = 2 * time.Hour
	// gapMaxFramesRead bounds the number of WebSocket frames read during one
	// gap repair visit even if a misbehaving origin replays old sequences.
	gapMaxFramesRead = maxUpstreamGapSpan + 16
)

type upstreamGap struct {
	did       string
	afterSeq  int64
	beforeSeq int64
}

type sparseBackoff struct {
	strikes int
	until   time.Time
}

// EnqueueUpstreamGap schedules a bounded, non-blocking direct origin fetch for
// upstream sequences strictly between afterSeq and beforeSeq. Gaps wider than
// maxUpstreamGapSpan, labelers currently in sparse/error cooldown, and bursts
// beyond gapQueueCapacity are dropped without blocking the caller.
func (engine *Engine) EnqueueUpstreamGap(did string, afterSeq, beforeSeq int64) {
	if did == "" || afterSeq <= 0 || beforeSeq <= afterSeq+1 {
		return
	}
	if beforeSeq-afterSeq-1 > maxUpstreamGapSpan {
		return
	}
	if engine.inGapCooldown(did) {
		return
	}
	select {
	case engine.gapQueue <- upstreamGap{did: did, afterSeq: afterSeq, beforeSeq: beforeSeq}:
	default:
		engine.logger.Debug("dropped upstream gap repair request: queue full",
			"did", did, "after_seq", afterSeq, "before_seq", beforeSeq)
	}
}

func (engine *Engine) runGapWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case gap := <-engine.gapQueue:
			if engine.inGapCooldown(gap.did) {
				continue
			}
			applied, err := engine.RepairUpstreamGap(ctx, gap.did, gap.afterSeq, gap.beforeSeq)
			if err != nil && ctx.Err() == nil {
				engine.recordGapCooldown(gap.did)
				engine.logger.DebugContext(ctx, "upstream gap repair failed",
					"did", gap.did, "after_seq", gap.afterSeq, "before_seq", gap.beforeSeq, "error", err)
				continue
			}
			if applied > 0 {
				engine.clearGapCooldown(gap.did)
			}
		}
	}
}

// RepairUpstreamGap dials the labeler's own subscribeLabels stream starting at
// afterSeq, collects any valid frames strictly between afterSeq and beforeSeq,
// and stores them without modifying the origin's sequential backfill cursor.
func (engine *Engine) RepairUpstreamGap(ctx context.Context, did string, afterSeq, beforeSeq int64) (int64, error) {
	if did == "" || afterSeq <= 0 || beforeSeq <= afterSeq+1 {
		return 0, nil
	}
	if beforeSeq-afterSeq-1 > maxUpstreamGapSpan {
		return 0, nil
	}

	originRow, found, err := engine.store.GetOrigin(ctx, did)
	if err != nil {
		return 0, fmt.Errorf("load origin %s: %w", did, err)
	}
	if !found {
		originRow = store.Origin{DID: did}
	}

	endpoint, endpointSource, err := engine.endpointFor(ctx, originRow)
	if err != nil {
		return 0, fmt.Errorf("resolve endpoint for %s: %w", did, err)
	}
	if endpoint != originRow.Endpoint || endpointSource != originRow.EndpointSource {
		if err := engine.validateEndpoint(endpoint); err != nil {
			return 0, fmt.Errorf("validate endpoint %q for %s: %w", endpoint, did, err)
		}
	}

	endpointURL, err := subscribeURL(engine.config.AllowPrivate, endpoint, afterSeq)
	if err != nil {
		return 0, err
	}
	dialCtx, cancelDial := context.WithTimeout(ctx, DefaultDialTimeout)
	connection, _, err := websocketDial(dialCtx, engine.guarded, endpointURL)
	cancelDial()
	if err != nil {
		return 0, fmt.Errorf("connect %s: %w", redactURL(endpointURL), err)
	}
	connection.SetReadLimit(16 << 20)

	visitCtx, cancelVisit := context.WithTimeout(ctx, gapRepairTimeout)
	type readResult struct {
		binary bool
		data   []byte
		err    error
	}
	frames := make(chan readResult, 32)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			kind, data, readErr := connection.Read(visitCtx)
			select {
			case frames <- readResult{binary: kind == websocketBinary, data: data, err: readErr}:
			case <-visitCtx.Done():
				return
			}
			if readErr != nil {
				return
			}
		}
	}()
	defer func() {
		cancelVisit()
		connection.CloseNow()
		<-readerDone
	}()

	var recovered []store.OriginFrame
	reachedBoundary := false
	framesRead := 0

	for framesRead < gapMaxFramesRead {
		idleTimer := time.NewTimer(gapRepairIdleTimeout)
		var msg readResult
		var gotMsg bool
		select {
		case msg = <-frames:
			gotMsg = true
		case <-idleTimer.C:
		case <-visitCtx.Done():
		}
		idleTimer.Stop()
		if !gotMsg {
			break
		}
		if msg.err != nil {
			if len(recovered) == 0 && ctx.Err() == nil && visitCtx.Err() == nil {
				return 0, fmt.Errorf("read %s: %w", redactURL(endpointURL), msg.err)
			}
			break
		}
		if !msg.binary {
			return 0, errors.New("expected binary WebSocket messages")
		}
		framesRead++

		message, info, unknown, err := decodeOriginFrame(msg.data)
		if err != nil {
			return 0, err
		}
		if unknown != "" || info != nil || message == nil || message.Seq <= 0 {
			continue
		}
		if message.Seq <= afterSeq {
			continue
		}
		if message.Seq >= beforeSeq {
			reachedBoundary = true
			break
		}
		if message.rejectReason != "" || len(message.Labels) == 0 {
			continue
		}
		events := make([]store.Event, len(message.Labels))
		malformed := false
		for position, label := range message.Labels {
			event, why := labelutil.Convert(did, position, message.Seq, label, message.RawLabels[position])
			if why != "" {
				malformed = true
				break
			}
			events[position] = event
		}
		if malformed {
			continue
		}
		recovered = append(recovered, store.OriginFrame{
			DID:        did,
			Seq:        message.Seq,
			Events:     events,
			ReceivedAt: engine.now(),
		})
	}

	if len(recovered) == 0 {
		// If the origin answered past beforeSeq (or went idle) with zero
		// frames inside the gap, its sequences are legitimately sparse; back
		// off probing this labeler so sparse streams do not trigger repeated dials.
		if reachedBoundary || framesRead > 0 {
			engine.recordGapCooldown(did)
		}
		return 0, nil
	}

	applied, duplicated, err := engine.store.ApplyOriginGapFrames(ctx, recovered)
	if err != nil {
		return 0, fmt.Errorf("apply repaired gap frames for %s: %w", did, err)
	}
	engine.clearGapCooldown(did)
	if applied > 0 {
		engine.logger.InfoContext(ctx, "repaired upstream label gap",
			"did", did, "after_seq", afterSeq, "before_seq", beforeSeq,
			"frames", len(recovered), "applied", applied, "duplicated", duplicated)
	}
	return applied, nil
}

func (engine *Engine) inGapCooldown(did string) bool {
	engine.gapMu.Lock()
	defer engine.gapMu.Unlock()
	entry, ok := engine.gapSparse[did]
	if !ok {
		return false
	}
	return engine.now().Before(entry.until)
}

func (engine *Engine) recordGapCooldown(did string) {
	engine.gapMu.Lock()
	defer engine.gapMu.Unlock()
	entry := engine.gapSparse[did]
	entry.strikes++
	delay := gapSparseCooldownBase
	for i := 1; i < entry.strikes && delay < gapSparseCooldownMax; i++ {
		delay *= 2
	}
	if delay > gapSparseCooldownMax {
		delay = gapSparseCooldownMax
	}
	entry.until = engine.now().Add(delay)
	engine.gapSparse[did] = entry
}

func (engine *Engine) clearGapCooldown(did string) {
	engine.gapMu.Lock()
	defer engine.gapMu.Unlock()
	delete(engine.gapSparse, did)
}
