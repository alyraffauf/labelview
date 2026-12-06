// Package jetstream consumes AT Protocol account lifecycle events from a
// Jetstream endpoint (filtering out all repository commits via a sentinel
// wantedCollections parameter) to purge deleted accounts and temporarily hide
// deactivated accounts until they reactivate.
package jetstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/coder/websocket"

	"labelview/internal/store"
)

const (
	// DefaultURL is Bluesky's public US-East Jetstream subscribe endpoint.
	DefaultURL = "wss://jetstream1.us-east.bsky.network/subscribe"
	// wantedCollectionFilter suppresses all commit events while still
	// receiving account and identity events.
	wantedCollectionFilter = "town.aly.labelview.none"
	cursorReplayOverlapUS  = 5_000_000 // 5s overlap across reconnects
	cursorFlushInterval    = 60 * time.Second
	batchWindow            = 500 * time.Millisecond
	maxBatchSize           = 64
	dialTimeout            = 15 * time.Second
	minReconnectDelay      = time.Second
	maxReconnectDelay      = 30 * time.Second
)

var (
	kindAccountCompact = []byte(`"kind":"account"`)
	kindAccountSpaced  = []byte(`"kind": "account"`)
	timeUSKey          = []byte(`"time_us":`)
)

// Store is the persistence contract used by the Jetstream consumer.
type Store interface {
	JetstreamCursor(context.Context) (int64, error)
	SaveJetstreamCursor(context.Context, int64) error
	ApplyAccountTransitions(context.Context, []store.AccountTransition, int64) (store.TransitionStats, error)
}

// Consumer subscribes to Jetstream account events and applies lifecycle
// transitions to the store until its context is canceled.
type Consumer struct {
	baseURL *url.URL
	store   Store
	logger  *slog.Logger
	http    *http.Client
}

type wireEvent struct {
	DID     string           `json:"did"`
	TimeUS  int64            `json:"time_us"`
	Kind    string           `json:"kind"`
	Account *wireAccountBody `json:"account"`
}

type wireAccountBody struct {
	Active bool   `json:"active"`
	DID    string `json:"did"`
	Status string `json:"status"`
	Time   string `json:"time"`
}

// New validates rawURL and constructs a Jetstream account lifecycle consumer.
func New(rawURL string, db Store, logger *slog.Logger) (*Consumer, error) {
	if db == nil {
		return nil, errors.New("jetstream consumer requires a store")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "ws" && parsed.Scheme != "wss") || parsed.Host == "" || parsed.User != nil {
		return nil, fmt.Errorf("jetstream URL must be a ws:// or wss:// URL with a host: %q", rawURL)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{
		baseURL: parsed,
		store:   db,
		logger:  logger,
		http:    &http.Client{},
	}, nil
}

// Run consumes Jetstream account events with automatic reconnect and backoff
// until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) {
	backoff := minReconnectDelay
	for ctx.Err() == nil {
		progressed, err := c.consumeOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if progressed {
			backoff = minReconnectDelay
		}
		c.logger.WarnContext(ctx, "jetstream account stream disconnected",
			"error", err, "retry_in", backoff.String())
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, maxReconnectDelay)
	}
}

func (c *Consumer) subscribeURL(cursorUS int64) string {
	endpoint := *c.baseURL
	query := endpoint.Query()
	query.Set("wantedCollections", wantedCollectionFilter)
	if cursorUS > 0 {
		resumeUS := cursorUS - cursorReplayOverlapUS
		if resumeUS < 1 {
			resumeUS = 1
		}
		query.Set("cursor", strconv.FormatInt(resumeUS, 10))
	} else {
		query.Del("cursor")
	}
	endpoint.RawQuery = query.Encode()
	return endpoint.String()
}

func (c *Consumer) consumeOnce(ctx context.Context) (bool, error) {
	savedCursor, err := c.store.JetstreamCursor(ctx)
	if err != nil {
		return false, fmt.Errorf("load jetstream cursor: %w", err)
	}
	endpoint := c.subscribeURL(savedCursor)
	dialCtx, cancelDial := context.WithTimeout(ctx, dialTimeout)
	conn, _, err := websocket.Dial(dialCtx, endpoint, &websocket.DialOptions{HTTPClient: c.http})
	cancelDial()
	if err != nil {
		return false, fmt.Errorf("dial jetstream: %w", err)
	}
	conn.SetReadLimit(4 << 20)

	var lastReadNano atomic.Int64
	lastReadNano.Store(time.Now().UnixNano())

	type readResult struct {
		data []byte
		err  error
	}
	streamCtx, cancelStream := context.WithCancel(ctx)
	incoming := make(chan readResult, 256)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			_, data, readErr := conn.Read(streamCtx)
			if readErr == nil {
				lastReadNano.Store(time.Now().UnixNano())
			}
			select {
			case incoming <- readResult{data: data, err: readErr}:
			case <-streamCtx.Done():
				return
			}
			if readErr != nil {
				return
			}
		}
	}()

	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-streamCtx.Done():
				return
			case <-ticker.C:
				if time.Since(time.Unix(0, lastReadNano.Load())) < time.Minute {
					continue
				}
				pingCtx, cancelPing := context.WithTimeout(streamCtx, 15*time.Second)
				pingErr := conn.Ping(pingCtx)
				cancelPing()
				if pingErr != nil && time.Since(time.Unix(0, lastReadNano.Load())) >= time.Minute {
					conn.CloseNow()
					return
				}
			}
		}
	}()

	var latestCursor int64
	persistedCursor := savedCursor
	pending := make([]store.AccountTransition, 0, maxBatchSize)

	batchTimer := time.NewTimer(batchWindow)
	if !batchTimer.Stop() {
		<-batchTimer.C
	}
	batchArmed := false
	stopBatchTimer := func() {
		if !batchArmed {
			return
		}
		if !batchTimer.Stop() {
			select {
			case <-batchTimer.C:
			default:
			}
		}
		batchArmed = false
	}

	flushPending := func(flushCtx context.Context, forceCursor bool) error {
		stopBatchTimer()
		if len(pending) > 0 {
			stats, err := c.store.ApplyAccountTransitions(flushCtx, pending, latestCursor)
			if err != nil {
				return err
			}
			pending = pending[:0]
			wrote := stats.Activated > 0 || stats.Deactivated > 0 || stats.Deleted > 0
			if wrote && latestCursor > persistedCursor {
				persistedCursor = latestCursor
			}
			if stats.DeletedEvents > 0 || stats.Activated > 0 {
				c.logger.InfoContext(flushCtx, "applied account lifecycle batch",
					"activated", stats.Activated,
					"deactivated", stats.Deactivated,
					"deleted", stats.Deleted,
					"purged_events", stats.DeletedEvents)
			}
		}
		if forceCursor && latestCursor > persistedCursor {
			if err := c.store.SaveJetstreamCursor(flushCtx, latestCursor); err != nil {
				return err
			}
			persistedCursor = latestCursor
		}
		return nil
	}

	defer func() {
		cancelStream()
		conn.CloseNow()
		<-pingDone
		<-readerDone
		stopBatchTimer()
		if len(pending) > 0 || latestCursor > persistedCursor {
			saveCtx, cancelSave := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_ = flushPending(saveCtx, true)
			cancelSave()
		}
	}()

	flushTicker := time.NewTicker(cursorFlushInterval)
	defer flushTicker.Stop()
	progressed := false

	for {
		select {
		case <-ctx.Done():
			return progressed, ctx.Err()
		case <-batchTimer.C:
			batchArmed = false
			if err := flushPending(ctx, false); err != nil {
				return progressed, err
			}
		case <-flushTicker.C:
			if err := flushPending(ctx, true); err != nil {
				return progressed, err
			}
		case msg := <-incoming:
			if msg.err != nil {
				return progressed, msg.err
			}
			tr, ok := parseAccountFrame(msg.data, &latestCursor)
			progressed = true
			if !ok {
				continue
			}
			pending = append(pending, tr)
			if len(pending) >= maxBatchSize {
				if err := flushPending(ctx, false); err != nil {
					return progressed, err
				}
			} else if !batchArmed {
				batchTimer.Reset(batchWindow)
				batchArmed = true
			}
		}
	}
}

func isAccountFrame(data []byte) bool {
	return bytes.Contains(data, kindAccountCompact) || bytes.Contains(data, kindAccountSpaced)
}

// extractTimeUS scans the JSON payload for "time_us":<int64> without
// allocating or decoding non-account (identity) frames.
func extractTimeUS(data []byte) int64 {
	idx := bytes.Index(data, timeUSKey)
	if idx < 0 {
		return 0
	}
	i := idx + len(timeUSKey)
	for i < len(data) && (data[i] == ' ' || data[i] == '\t') {
		i++
	}
	var val int64
	digits := 0
	for i < len(data) && data[i] >= '0' && data[i] <= '9' {
		val = val*10 + int64(data[i]-'0')
		i++
		digits++
	}
	if digits == 0 {
		return 0
	}
	return val
}

func parseAccountFrame(data []byte, latestCursor *int64) (store.AccountTransition, bool) {
	if !isAccountFrame(data) {
		if ts := extractTimeUS(data); ts > *latestCursor {
			*latestCursor = ts
		}
		return store.AccountTransition{}, false
	}

	var ev wireEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return store.AccountTransition{}, false
	}
	if ev.TimeUS > *latestCursor {
		*latestCursor = ev.TimeUS
	}
	if ev.Kind != "account" || ev.Account == nil {
		return store.AccountTransition{}, false
	}
	did := ev.Account.DID
	if did == "" {
		did = ev.DID
	}
	if _, err := syntax.ParseDID(did); err != nil {
		return store.AccountTransition{}, false
	}

	if ev.Account.Active {
		return store.AccountTransition{
			DID:    did,
			Action: store.AccountActivate,
		}, true
	}
	switch ev.Account.Status {
	case "deactivated":
		return store.AccountTransition{
			DID:    did,
			Action: store.AccountDeactivate,
			At:     parseEventTime(ev.Account.Time, ev.TimeUS),
		}, true
	case "deleted":
		return store.AccountTransition{
			DID:    did,
			Action: store.AccountDelete,
		}, true
	default:
		// Non-user takedown/suspension/throttled statuses stay visible so
		// moderation labels (e.g. !takedown) remain inspectable.
		return store.AccountTransition{}, false
	}
}

func parseEventTime(raw string, timeUS int64) time.Time {
	if raw != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return parsed.UTC()
		}
	}
	if timeUS > 0 {
		return time.UnixMicro(timeUS).UTC()
	}
	return time.Now().UTC()
}
