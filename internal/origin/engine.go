// Package origin backfills label history directly from each labeler's own
// com.atproto.label.subscribeLabels stream, beyond the hosted relay's
// retention window. It runs independently of the sequenced relay mirror and
// never synthesizes relay sequence numbers: backfilled labels are stored
// under the labeler's own upstream sequence only.
package origin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"labelview/internal/labelutil"
	"labelview/internal/store"
)

const (
	// DefaultWorkers bounds concurrent origin visits.
	DefaultWorkers = 8
	// DefaultIdleTimeout releases a worker from an origin whose stream has
	// gone quiet, so busy workers cannot starve the rest of the network.
	DefaultIdleTimeout = 60 * time.Second
	// DefaultVisitTimeout caps how long one worker stays on an active origin
	// stream before yielding so nonstop labelers cannot starve other origins.
	DefaultVisitTimeout = 2 * time.Minute
	// DefaultRevisitInterval is how often a quiet origin is revisited.
	DefaultRevisitInterval = 10 * time.Minute
	DefaultBackoffBase     = 30 * time.Second
	DefaultBackoffMax      = time.Hour
	// DefaultDIDResolver resolves did:plc documents via GET /{did}. It is
	// operator configuration (a PLC directory mirror may be substituted) and
	// is not address-guarded; labeler endpoints and direct did:web documents
	// always are. To resolve via a Slingshot instance instead, set
	// Config.SlingshotURL.
	DefaultDIDResolver          = "https://plc.directory"
	DefaultDialTimeout          = 15 * time.Second
	subscribeMethod             = "com.atproto.label.subscribeLabels"
	subscribePath               = "/xrpc/com.atproto.label.subscribeLabels"
	slingshotResolveServicePath = "/xrpc/com.bad-example.identity.resolveService"
	atProtoLabelerServiceID     = "#atproto_labeler"
	atProtoLabelerType          = "AtprotoLabeler"
	revisitInitialIdleTimeout   = 10 * time.Second
	originBatchMaxFrames        = 500
	originBatchMaxEvents        = 1500
)

// originBatchFlushDelay bounds how long a partial batch waits before flushing
// to SQLite; variable so tests can exercise mid-stream flushes quickly.
var originBatchFlushDelay = 500 * time.Millisecond

type Config struct {
	// Workers bounds concurrent origin visits.
	Workers int
	// MaxOrigins limits backfill to the first N discovered origins in DID
	// order. Zero visits all. It exists to bound test and rollout traffic;
	// deferred origins are reported honestly as deferred.
	MaxOrigins int
	// IdleTimeout releases a worker when an origin stream stays quiet.
	IdleTimeout time.Duration
	// VisitTimeout bounds one active visit so heavy nonstop streams yield
	// their worker slot to other origins in round-robin order.
	VisitTimeout time.Duration
	// RevisitInterval is how soon a released origin is visited again.
	RevisitInterval time.Duration
	BackoffBase     time.Duration
	BackoffMax      time.Duration
	// DIDResolver is the did:plc document resolution base URL used when
	// SlingshotURL is empty.
	DIDResolver string
	// SlingshotURL is an optional Slingshot base URL. When set, both did:plc
	// and did:web labeler endpoints are resolved via Slingshot's
	// com.bad-example.identity.resolveService endpoint instead of fetching
	// DID documents directly.
	SlingshotURL string
	// AllowPrivate disables the outbound address guard and port restriction.
	// It exists so deterministic tests can serve fake origins on loopback.
	AllowPrivate bool
	Logger       *slog.Logger
}

type Engine struct {
	store     *store.Store
	config    Config
	logger    *slog.Logger
	guarded   *http.Client
	resolver  *http.Client
	now       func() time.Time
	gapQueue  chan upstreamGap
	gapMu     sync.Mutex
	gapSparse map[string]sparseBackoff
}

func New(config Config, db *store.Store) (*Engine, error) {
	if db == nil {
		return nil, errors.New("origin engine requires a store")
	}
	if config.Workers < 0 {
		return nil, errors.New("origin worker count must be nonnegative")
	}
	if config.Workers == 0 {
		config.Workers = DefaultWorkers
	}
	if config.MaxOrigins < 0 {
		return nil, errors.New("origin limit must be nonnegative")
	}
	if config.IdleTimeout < 0 {
		return nil, errors.New("origin idle timeout must be nonnegative")
	}
	if config.IdleTimeout == 0 {
		config.IdleTimeout = DefaultIdleTimeout
	}
	if config.VisitTimeout < 0 {
		return nil, errors.New("origin visit timeout must be nonnegative")
	}
	if config.VisitTimeout == 0 {
		config.VisitTimeout = DefaultVisitTimeout
	}
	if config.RevisitInterval < 0 {
		return nil, errors.New("origin revisit interval must be nonnegative")
	}
	if config.RevisitInterval == 0 {
		config.RevisitInterval = DefaultRevisitInterval
	}
	if config.BackoffBase < 0 || config.BackoffMax < 0 {
		return nil, errors.New("origin backoff durations must be nonnegative")
	}
	if config.BackoffBase == 0 {
		config.BackoffBase = DefaultBackoffBase
	}
	if config.BackoffMax < config.BackoffBase {
		config.BackoffMax = max(DefaultBackoffMax, config.BackoffBase)
	}
	if config.DIDResolver == "" {
		config.DIDResolver = DefaultDIDResolver
	} else if err := validateResolverURL(config.DIDResolver); err != nil {
		return nil, fmt.Errorf("DID resolver URL: %w", err)
	}
	if config.SlingshotURL != "" {
		if err := validateResolverURL(config.SlingshotURL); err != nil {
			return nil, fmt.Errorf("Slingshot URL: %w", err)
		}
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	return &Engine{
		store:   db,
		config:  config,
		logger:  config.Logger,
		guarded: guardedClient(config.AllowPrivate),
		resolver: &http.Client{CheckRedirect: func(request *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("gave up after %d redirects", len(via))
			}
			return nil
		}},
		now:       time.Now,
		gapQueue:  make(chan upstreamGap, gapQueueCapacity),
		gapSparse: make(map[string]sparseBackoff),
	}, nil
}

// engineState tracks in-memory scheduling state shared between the
// supervisor loop and worker goroutines.
type engineState struct {
	mu       sync.Mutex
	visiting map[string]bool
	backoff  map[string]time.Time
}

func (state *engineState) beginVisit(did string) {
	state.mu.Lock()
	state.visiting[did] = true
	state.mu.Unlock()
}

func (state *engineState) endVisit(did string) {
	state.mu.Lock()
	delete(state.visiting, did)
	state.mu.Unlock()
}

func (state *engineState) isVisiting(did string) bool {
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.visiting[did]
}

func (state *engineState) setBackoff(did string, until time.Time) {
	state.mu.Lock()
	state.backoff[did] = until
	state.mu.Unlock()
}

func (state *engineState) clearBackoff(did string) {
	state.mu.Lock()
	delete(state.backoff, did)
	state.mu.Unlock()
}

func (state *engineState) backoffUntil(did string) (time.Time, bool) {
	state.mu.Lock()
	defer state.mu.Unlock()
	until, ok := state.backoff[did]
	return until, ok
}

// Run schedules origin visits until cancelled, then waits for all active
// worker goroutines to exit so callers can close the database safely. Visits
// are bounded by the worker count, quiet origins release their worker after
// IdleTimeout, active nonstop streams yield after VisitTimeout, and failing
// origins back off exponentially.
func (engine *Engine) Run(ctx context.Context) error {
	slots := make(chan struct{}, engine.config.Workers)
	slotFreed := make(chan struct{}, 1)
	state := &engineState{visiting: map[string]bool{}, backoff: map[string]time.Time{}}
	tick := scheduleTick(engine.config.RevisitInterval)
	var wg sync.WaitGroup
	for range gapRepairWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			engine.runGapWorker(ctx)
		}()
	}
	for ctx.Err() == nil {
		engine.dispatch(ctx, slots, slotFreed, state, &wg)
		waitOrWake(ctx, tick, slotFreed)
	}
	wg.Wait()
	return ctx.Err()
}

func scheduleTick(revisit time.Duration) time.Duration {
	tick := revisit / 16
	if tick < 250*time.Millisecond {
		tick = 250 * time.Millisecond
	}
	if tick > 10*time.Second {
		tick = 10 * time.Second
	}
	return tick
}

func waitOrWake(ctx context.Context, delay time.Duration, wake <-chan struct{}) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-wake:
		return true
	case <-timer.C:
		return true
	}
}

func (engine *Engine) dispatch(ctx context.Context, slots chan struct{}, slotFreed chan struct{}, state *engineState, wg *sync.WaitGroup) {
	origins, err := engine.store.ListAllOrigins(ctx)
	if err != nil {
		if ctx.Err() == nil {
			engine.logger.WarnContext(ctx, "load origins for scheduling", "error", err)
		}
		return
	}
	eligible := origins
	if engine.config.MaxOrigins > 0 && len(origins) > engine.config.MaxOrigins {
		eligible = origins[:engine.config.MaxOrigins]
		engine.deferOrigins(ctx, origins[engine.config.MaxOrigins:], state)
	}
	// Prioritize pending and active backfills ahead of quiet/backoff revisits
	// so periodic revisit waves cannot starve catching-up labelers. Within
	// each tier, visit least recently attempted first for fairness.
	sort.SliceStable(eligible, func(i, j int) bool {
		pi, pj := schedulePriority(eligible[i].Status), schedulePriority(eligible[j].Status)
		if pi != pj {
			return pi < pj
		}
		if !eligible[i].LastAttemptAt.Equal(eligible[j].LastAttemptAt) {
			return eligible[i].LastAttemptAt.Before(eligible[j].LastAttemptAt)
		}
		return eligible[i].DID < eligible[j].DID
	})
	now := time.Now()
	for _, origin := range eligible {
		if ctx.Err() != nil {
			return
		}
		if state.isVisiting(origin.DID) || !engine.dueFor(origin, now, state) {
			continue
		}
		select {
		case slots <- struct{}{}:
		default:
			return // all workers busy
		}
		state.beginVisit(origin.DID)
		wg.Add(1)
		go func(origin store.Origin) {
			defer func() {
				<-slots
				state.endVisit(origin.DID)
				select {
				case slotFreed <- struct{}{}:
				default:
				}
				wg.Done()
			}()
			engine.visit(ctx, origin, state)
		}(origin)
	}
}

// deferOrigins marks discovered origins beyond the configured cap so their
// status honestly reports that the engine has not attempted them.
func (engine *Engine) deferOrigins(ctx context.Context, origins []store.Origin, state *engineState) {
	for _, origin := range origins {
		if origin.Status != store.OriginPending || state.isVisiting(origin.DID) {
			continue
		}
		if err := engine.store.MarkOriginResult(ctx, origin.DID, store.OriginOutcome{
			Status:   store.OriginDeferred,
			Attempts: origin.Attempts,
		}); err != nil {
			engine.logger.WarnContext(ctx, "defer origin", "did", origin.DID, "error", err)
		}
	}
}

// dueFor reports whether an origin should be visited now.
func (engine *Engine) dueFor(origin store.Origin, now time.Time, state *engineState) bool {
	if origin.LastAttemptAt.IsZero() ||
		origin.Status == store.OriginPending ||
		origin.Status == store.OriginActive ||
		origin.Status == store.OriginDeferred {
		return true
	}
	next := origin.LastAttemptAt.Add(engine.config.RevisitInterval)
	if origin.Status == store.OriginBackoff {
		next = origin.LastAttemptAt.Add(engine.backoffDelay(origin.Attempts))
	}
	if until, ok := state.backoffUntil(origin.DID); ok && until.After(next) {
		next = until
	}
	return !next.After(now)
}

func (engine *Engine) backoffDelay(attempts int64) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	delay := engine.config.BackoffBase
	for range attempts - 1 {
		delay *= 2
		if delay >= engine.config.BackoffMax {
			return engine.config.BackoffMax
		}
	}
	return min(delay, engine.config.BackoffMax)
}

func (engine *Engine) visit(ctx context.Context, origin store.Origin, state *engineState) {
	if ctx.Err() != nil {
		return
	}
	outcome, err := engine.consume(ctx, origin)
	if ctx.Err() != nil {
		return // shutdown mid-visit: keep the durable state untouched
	}
	if err != nil {
		engine.logger.WarnContext(ctx, "visit origin", "did", origin.DID, "error", err)
		return
	}
	if outcome.Status == store.OriginBackoff {
		state.setBackoff(origin.DID, time.Now().Add(engine.backoffDelay(outcome.Attempts)))
	} else {
		state.clearBackoff(origin.DID)
	}
	if err := engine.store.MarkOriginResult(ctx, origin.DID, outcome); err != nil {
		engine.logger.WarnContext(ctx, "record origin visit result", "did", origin.DID, "error", err)
	}
}

// consume connects to one origin's subscribeLabels stream at its durable
// cursor and applies messages until the stream goes quiet, fails, or the
// context is cancelled. Quiet streams release the worker; failures are
// reported for backoff.
func (engine *Engine) consume(ctx context.Context, origin store.Origin) (store.OriginOutcome, error) {
	attempts := origin.Attempts
	endpoint, endpointSource, err := engine.endpointFor(ctx, origin)
	if err != nil {
		return store.OriginOutcome{
			Status: store.OriginBackoff, Attempts: attempts + 1, LastError: err.Error(),
		}, nil
	}
	// A freshly verified endpoint is persisted with the visit result.
	if endpoint != origin.Endpoint || endpointSource != origin.EndpointSource {
		if err := engine.validateEndpoint(endpoint); err != nil {
			return store.OriginOutcome{
				Status: store.OriginBackoff, Attempts: attempts + 1,
				LastError: fmt.Sprintf("endpoint %q: %v", endpoint, err),
			}, nil
		}
	}
	outcome := store.OriginOutcome{Status: store.OriginQuiet, Attempts: 0}
	if endpoint != origin.Endpoint || endpointSource != origin.EndpointSource {
		outcome.ResolvedEndpoint, outcome.ResolvedSource = endpoint, endpointSource
	}
	// fail records a failed visit while preserving the verified endpoint, so
	// a broken stream does not force a re-resolution on the next visit.
	fail := func(err error) store.OriginOutcome {
		outcome.Status = store.OriginBackoff
		outcome.Attempts = attempts + 1
		outcome.LastError = err.Error()
		return outcome
	}

	endpointURL, err := subscribeURL(engine.config.AllowPrivate, endpoint, origin.Cursor)
	if err != nil {
		return fail(err), nil
	}
	dialContext, cancelDial := context.WithTimeout(ctx, DefaultDialTimeout)
	connection, _, err := websocketDial(dialContext, engine.guarded, endpointURL)
	cancelDial()
	if err != nil {
		return fail(fmt.Errorf("connect %s: %v", redactURL(endpointURL), err)), nil
	}
	defer connection.CloseNow()
	connection.SetReadLimit(16 << 20)

	cursor := origin.Cursor
	unknownSeen := make(map[string]bool)
	var rejectedThisVisit int64
	var lastRejectReason string
	defer func() {
		if rejectedThisVisit > 1 {
			engine.logger.WarnContext(ctx, "skipped additional malformed origin messages during visit",
				"did", origin.DID, "count", rejectedThisVisit-1, "last_reason", lastRejectReason)
		}
	}()
	visitCtx, cancelVisit := context.WithTimeout(ctx, engine.config.VisitTimeout)
	receivedAny := false
	advanced := false

	type readResult struct {
		binary bool
		data   []byte
		err    error
	}
	// Run connection.Read on visitCtx in a dedicated goroutine so periodic
	// batch flushes never cancel a Read context (in coder/websocket, any Read
	// context cancellation or deadline closes the underlying connection).
	frames := make(chan readResult, 64)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			kind, data, err := connection.Read(visitCtx)
			select {
			case frames <- readResult{binary: kind == websocketBinary, data: data, err: err}:
			case <-visitCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() {
		cancelVisit()
		connection.CloseNow()
		<-readerDone
	}()

	var pending []store.OriginFrame
	pendingEvents := 0
	var firstPendingAt time.Time
	lastActivityAt := time.Now()
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		batch := pending
		pending = nil
		pendingEvents = 0
		firstPendingAt = time.Time{}
		applied, duplicated, err := engine.store.ApplyOriginFrames(ctx, batch)
		if err != nil {
			return err
		}
		if applied > 0 {
			engine.logger.DebugContext(ctx, "backfilled origin labels",
				"did", origin.DID, "frames", len(batch), "applied", applied, "duplicated", duplicated)
		}
		return nil
	}

	finishIdle := func() (store.OriginOutcome, error) {
		if err := flush(); err != nil {
			return fail(fmt.Errorf("flush origin batch: %v", err)), nil
		}
		if advanced && behindKnownHead(cursor, origin.KnownUpstreamSeq) {
			outcome.Status = store.OriginActive
		}
		return outcome, nil
	}

	for visitCtx.Err() == nil {
		now := time.Now()
		idleLimit := engine.config.IdleTimeout
		if !receivedAny && (origin.Status == store.OriginQuiet || origin.Status == store.OriginBackoff) && idleLimit > revisitInitialIdleTimeout {
			idleLimit = revisitInitialIdleTimeout
		}
		wait := idleLimit - now.Sub(lastActivityAt)
		if wait <= 0 {
			return finishIdle()
		}
		var flushTimer *time.Timer
		var flushCh <-chan time.Time
		if len(pending) > 0 {
			untilFlush := originBatchFlushDelay - now.Sub(firstPendingAt)
			if untilFlush <= 0 {
				if err := flush(); err != nil {
					return fail(fmt.Errorf("flush origin batch: %v", err)), nil
				}
				continue
			}
			flushTimer = time.NewTimer(untilFlush)
			flushCh = flushTimer.C
		}
		idleTimer := time.NewTimer(wait)
		var msg readResult
		var gotMsg, firedFlush, firedIdle, firedVisit bool
		select {
		case msg = <-frames:
			gotMsg = true
		case <-flushCh:
			firedFlush = true
		case <-idleTimer.C:
			firedIdle = true
		case <-visitCtx.Done():
			firedVisit = true
		}
		idleTimer.Stop()
		if flushTimer != nil {
			flushTimer.Stop()
		}
		if firedFlush {
			if err := flush(); err != nil {
				return fail(fmt.Errorf("flush origin batch: %v", err)), nil
			}
			continue
		}
		if firedIdle {
			return finishIdle()
		}
		if firedVisit {
			if ctx.Err() != nil {
				return outcome, nil
			}
			if flushErr := flush(); flushErr != nil {
				return fail(fmt.Errorf("flush origin batch: %v", flushErr)), nil
			}
			if receivedAny {
				outcome.Status = store.OriginActive
			}
			return outcome, nil // active stream: yield the worker for fairness
		}
		if !gotMsg || msg.err != nil {
			if ctx.Err() != nil {
				return outcome, nil
			}
			if flushErr := flush(); flushErr != nil {
				return fail(fmt.Errorf("flush origin batch: %v", flushErr)), nil
			}
			if visitCtx.Err() != nil {
				if receivedAny {
					outcome.Status = store.OriginActive
				}
				return outcome, nil // active stream: yield the worker for fairness
			}
			return fail(fmt.Errorf("stream from %s: %v", redactURL(endpointURL), msg.err)), nil
		}
		lastActivityAt = time.Now()
		if !msg.binary {
			if flushErr := flush(); flushErr != nil {
				return fail(fmt.Errorf("flush origin batch: %v", flushErr)), nil
			}
			return fail(errors.New("expected binary WebSocket messages")), nil
		}
		message, info, unknown, err := decodeOriginFrame(msg.data)
		if err != nil {
			if flushErr := flush(); flushErr != nil {
				return fail(fmt.Errorf("flush origin batch: %v", flushErr)), nil
			}
			// The frame cannot even be identified, so it cannot be skipped
			// safely: disconnect and resume from the durable cursor.
			return fail(err), nil
		}
		if unknown != "" {
			if !unknownSeen[unknown] {
				unknownSeen[unknown] = true
				engine.logger.WarnContext(ctx, "ignoring unknown origin message",
					"did", origin.DID, "type", unknown)
			}
			continue
		}
		if info != nil {
			engine.logger.InfoContext(ctx, "origin stream notice", "did", origin.DID,
				"name", info.Name, "message", info.Message)
			continue
		}
		receivedAny = true
		if message.Seq <= 0 {
			continue
		}
		if message.Seq <= cursor {
			continue
		}
		receivedAt := lastActivityAt
		enqueue := func(frame store.OriginFrame) error {
			if len(pending) == 0 {
				firstPendingAt = receivedAt
			}
			pending = append(pending, frame)
			pendingEvents += len(frame.Events)
			cursor = frame.Seq
			advanced = true
			if len(pending) >= originBatchMaxFrames || pendingEvents >= originBatchMaxEvents ||
				time.Since(firstPendingAt) >= originBatchFlushDelay {
				return flush()
			}
			return nil
		}
		if reason := message.rejectReason; reason != "" || len(message.Labels) == 0 {
			if len(message.Labels) == 0 && reason == "" {
				reason = "MissingRequiredField: origin message carries no labels"
			}
			if err := enqueue(store.OriginFrame{
				DID: origin.DID, Seq: message.Seq, ReceivedAt: receivedAt, RejectedReason: reason,
			}); err != nil {
				return fail(fmt.Errorf("reject origin message %d: %v", message.Seq, err)), nil
			}
			continue
		}
		events := make([]store.Event, len(message.Labels))
		reason := ""
		for position, label := range message.Labels {
			event, why := labelutil.Convert(origin.DID, position, message.Seq, label, message.RawLabels[position])
			if why != "" {
				reason = why
				break
			}
			events[position] = event
		}
		if reason != "" {
			rejectedThisVisit++
			lastRejectReason = reason
			if rejectedThisVisit == 1 {
				engine.logger.WarnContext(ctx, "skipped malformed origin message",
					"did", origin.DID, "seq", message.Seq, "reason", reason)
			}
			if err := enqueue(store.OriginFrame{
				DID: origin.DID, Seq: message.Seq, ReceivedAt: receivedAt, RejectedReason: reason,
			}); err != nil {
				return fail(fmt.Errorf("reject origin message %d: %v", message.Seq, err)), nil
			}
			continue
		}
		if err := enqueue(store.OriginFrame{
			DID: origin.DID, Seq: message.Seq, Events: events, ReceivedAt: receivedAt,
		}); err != nil {
			return fail(fmt.Errorf("apply origin message %d: %v", message.Seq, err)), nil
		}
	}
	if ctx.Err() == nil {
		if err := flush(); err != nil {
			return fail(fmt.Errorf("flush origin batch: %v", err)), nil
		}
		if visitCtx.Err() != nil && receivedAny {
			outcome.Status = store.OriginActive
		}
	}
	return outcome, nil
}

// behindKnownHead reports whether the origin's backfill cursor is still behind
// the latest upstream sequence reported by the relay registry.
func behindKnownHead(cursor int64, knownUpstreamSeq *int64) bool {
	return knownUpstreamSeq != nil && *knownUpstreamSeq > 0 && cursor < *knownUpstreamSeq
}

// schedulePriority places pending and active backfills ahead of periodic
// quiet/backoff revisits so idle revisit waves cannot starve catching-up
// labelers.
func schedulePriority(status string) int {
	switch status {
	case store.OriginPending, store.OriginActive:
		return 0
	default:
		return 1
	}
}

// endpointFor picks the endpoint for one origin: the labeler's own DID
// document when it can be resolved (verified provenance), otherwise the
// normalized registry-reported hint when resolution failed transiently. A
// resolved DID document that advertises no AtprotoLabeler service or a
// blocked endpoint is reported honestly instead of falling back silently.
// Previously verified DID-document endpoints are re-resolved after failures
// so migrated labelers recover.
func (engine *Engine) endpointFor(ctx context.Context, origin store.Origin) (string, string, error) {
	if origin.Endpoint != "" && origin.EndpointSource == "didDocument" &&
		origin.Status != store.OriginBackoff && origin.Attempts == 0 {
		if err := engine.validateEndpoint(origin.Endpoint); err == nil {
			return origin.Endpoint, "didDocument", nil
		}
	}
	resolved, resolveErr := engine.resolveDIDEndpoint(ctx, origin.DID)
	if resolveErr == nil {
		if err := engine.validateEndpoint(resolved); err == nil {
			return resolved, "didDocument", nil
		} else {
			return "", "", fmt.Errorf("no usable endpoint: DID document endpoint %q: %v", resolved, err)
		}
	}
	if errors.Is(resolveErr, errNoLabelerService) {
		return "", "", fmt.Errorf("no usable endpoint: %v", resolveErr)
	}
	if origin.Endpoint != "" && origin.EndpointSource == "didDocument" {
		if err := engine.validateEndpoint(origin.Endpoint); err == nil {
			return origin.Endpoint, "didDocument", nil
		}
	}
	if origin.Endpoint != "" {
		hint := normalizeRegistryEndpoint(origin.Endpoint)
		if err := engine.validateEndpoint(hint); err != nil {
			return "", "", fmt.Errorf("no usable endpoint: DID resolution: %v; registry hint %q: %v",
				resolveErr, origin.Endpoint, err)
		}
		return hint, "registry", nil
	}
	return "", "", fmt.Errorf("no usable endpoint: DID resolution: %v", resolveErr)
}

// validateEndpoint enforces the outbound origin access policy on a base
// URL: HTTP(S) only, no credentials, query or fragment, standard web ports,
// and no local-address hostnames. The dial-time guard re-verifies every
// resolved address, including redirects.
func (engine *Engine) validateEndpoint(endpoint string) error {
	return validateEndpointURL(engine.config.AllowPrivate, endpoint)
}

// subscribeURL builds the labeler's subscribeLabels WebSocket URL at cursor.
func subscribeURL(allowPrivate bool, endpoint string, cursor int64) (string, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	if err := validateEndpointURL(allowPrivate, endpoint); err != nil {
		return "", err
	}
	endpointURL := parsed.JoinPath(subscribePath)
	endpointURL.RawQuery = "cursor=" + url.QueryEscape(strconv.FormatInt(cursor, 10))
	if endpointURL.Scheme == "https" {
		endpointURL.Scheme = "wss"
	} else {
		endpointURL.Scheme = "ws"
	}
	return endpointURL.String(), nil
}

// redactURL strips the query (which carries nothing sensitive, but keeps
// logs tidy).
func redactURL(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	parsed.RawQuery = ""
	return parsed.String()
}
