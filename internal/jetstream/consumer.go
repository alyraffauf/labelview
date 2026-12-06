// Package jetstream consumes AT Protocol account lifecycle events from a
// Jetstream endpoint (filtering out all repository commits via a sentinel
// wantedCollections parameter) to purge deleted accounts and temporarily hide
// deactivated accounts until they reactivate.
package jetstream

import (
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
)

const (
	// DefaultURL is Bluesky's public US-East Jetstream subscribe endpoint.
	DefaultURL = "wss://jetstream1.us-east.bsky.network/subscribe"
	// wantedCollectionFilter suppresses all commit events while still
	// receiving account and identity events.
	wantedCollectionFilter = "town.aly.labelview.none"
	cursorReplayOverlapUS  = 5_000_000 // 5s overlap across reconnects
	cursorFlushInterval    = 5 * time.Second
	dialTimeout            = 15 * time.Second
	minReconnectDelay      = time.Second
	maxReconnectDelay      = 30 * time.Second
)

// Store is the persistence contract used by the Jetstream consumer.
type Store interface {
	JetstreamCursor(context.Context) (int64, error)
	SaveJetstreamCursor(context.Context, int64) error
	DeactivateAccount(context.Context, string, time.Time, int64) error
	ActivateAccount(context.Context, string, int64) (bool, error)
	DeleteAccount(context.Context, string, int64) (int64, error)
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
	var persistedCursor int64 = savedCursor
	flushCursor := func(flushCtx context.Context) {
		if latestCursor > persistedCursor {
			if err := c.store.SaveJetstreamCursor(flushCtx, latestCursor); err == nil {
				persistedCursor = latestCursor
			}
		}
	}

	defer func() {
		cancelStream()
		conn.CloseNow()
		<-pingDone
		<-readerDone
		if latestCursor > persistedCursor {
			saveCtx, cancelSave := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			flushCursor(saveCtx)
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
		case <-flushTicker.C:
			flushCursor(ctx)
		case msg := <-incoming:
			if msg.err != nil {
				return progressed, msg.err
			}
			if err := c.handleFrame(ctx, msg.data, &latestCursor, &persistedCursor); err != nil {
				return progressed, err
			}
			progressed = true
		}
	}
}

func (c *Consumer) handleFrame(ctx context.Context, data []byte, latestCursor, persistedCursor *int64) error {
	var ev wireEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return nil // ignore malformed JSON frames
	}
	if ev.TimeUS > *latestCursor {
		*latestCursor = ev.TimeUS
	}
	if ev.Kind != "account" || ev.Account == nil {
		return nil
	}
	did := ev.Account.DID
	if did == "" {
		did = ev.DID
	}
	if _, err := syntax.ParseDID(did); err != nil {
		return nil
	}

	if ev.Account.Active {
		reactivated, err := c.store.ActivateAccount(ctx, did, ev.TimeUS)
		if err != nil {
			return fmt.Errorf("activate account %s: %w", did, err)
		}
		if reactivated {
			if ev.TimeUS > *persistedCursor {
				*persistedCursor = ev.TimeUS
			}
			c.logger.InfoContext(ctx, "reactivated account", "did", did)
		}
		return nil
	}

	switch ev.Account.Status {
	case "deactivated":
		at := parseEventTime(ev.Account.Time, ev.TimeUS)
		if err := c.store.DeactivateAccount(ctx, did, at, ev.TimeUS); err != nil {
			return fmt.Errorf("deactivate account %s: %w", did, err)
		}
		if ev.TimeUS > *persistedCursor {
			*persistedCursor = ev.TimeUS
		}
		c.logger.DebugContext(ctx, "deactivated account", "did", did)
	case "deleted":
		deletedEvents, err := c.store.DeleteAccount(ctx, did, ev.TimeUS)
		if err != nil {
			return fmt.Errorf("delete account %s: %w", did, err)
		}
		if deletedEvents > 0 {
			if ev.TimeUS > *persistedCursor {
				*persistedCursor = ev.TimeUS
			}
			c.logger.InfoContext(ctx, "purged deleted account", "did", did, "events", deletedEvents)
		}
	default:
		// Non-user takedown/suspension/throttled statuses stay visible so
		// moderation labels (e.g. !takedown) remain inspectable.
	}
	return nil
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
