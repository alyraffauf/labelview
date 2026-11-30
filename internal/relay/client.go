// Package relay consumes the community labeler registry and its sequenced stream.
package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultURL             = "https://relay.labeler.community"
	DefaultBootstrapEvents = 100_000
	// preRetentionHistory marks sequences the relay no longer retains, below
	// its advertised retention floor.
	preRetentionHistory = "PreRetentionHistory"
	// retainedButSkipped marks retained sequences the bounded bootstrap chose
	// not to replay.
	retainedButSkipped = "RetainedButSkipped"
	outdatedCursor     = "OutdatedCursor"
)

// Sink owns durable state. ApplyLabels and ApplyService must update the
// cursor atomically with the frame's data; frames they reject with a
// *RejectedFrame are quarantined by the caller instead of being retried.
// Registry and stream calls may run concurrently.
type Sink interface {
	Cursor(context.Context) (*int64, error)
	ApplyLabels(context.Context, Labels) error
	ApplyService(context.Context, Service) error
	Quarantine(context.Context, Quarantined) error
	ReplaceRegistry(context.Context, RegistrySnapshot) error
}

// BatchSink is optionally implemented by sinks that can persist multiple
// consecutive label frames in one durable transaction. If any frame in the
// batch fails deterministic validation, ApplyLabelsBatch returns *RejectedFrame
// and the stream falls back to per-frame ApplyLabels/Quarantine.
type BatchSink interface {
	ApplyLabelsBatch(context.Context, []Labels) error
}

// Gap describes an exclusive sequence interval preceding a frame.
type Gap struct {
	After  int64
	Before int64
	Reason string
}

// RejectedFrame reports a relay frame whose content failed deterministic
// validation. The stream quarantines such frames with their raw bytes and
// continues past them; any other Apply error is treated as transient and
// replayed after reconnecting.
type RejectedFrame struct {
	Reason string
}

func (err *RejectedFrame) Error() string { return "frame rejected: " + err.Reason }

// Quarantined is one deterministically rejected frame, recorded atomically
// with the cursor advance and any pending gaps.
type Quarantined struct {
	Seq    int64
	Raw    []byte
	Reason string
	Gaps   []Gap
}

type Labeler struct {
	DID             string   `json:"did"`
	Endpoint        string   `json:"endpoint"`
	CreatedAt       string   `json:"createdAt"`
	UpdatedAt       string   `json:"updatedAt"`
	Source          string   `json:"source"`
	Enabled         bool     `json:"enabled"`
	LastUpstreamSeq *int64   `json:"last_upstream_seq"`
	Declarations    []string `json:"declarations"`
}

// RegistrySnapshot is one complete registry snapshot: the entries that
// converted, each with the raw JSON it was decoded from, and the entries
// that could not be decoded or converted, isolated so the valid majority
// still applies.
type RegistrySnapshot struct {
	Entries []RegistryEntry
	Invalid []InvalidRegistryEntry
}

type RegistryEntry struct {
	Labeler
	// Raw is the original JSON bytes of the entry.
	Raw []byte
}

type InvalidRegistryEntry struct {
	// DID is a best-effort DID extracted from the raw entry, if the entry's
	// did field could be read.
	DID    string
	Reason string
	Raw    []byte
}

type Config struct {
	URL        string
	HTTPClient *http.Client
	// BootstrapEvents limits the initial replay by distance from the relay head.
	// Zero uses DefaultBootstrapEvents. A durable cursor takes precedence.
	BootstrapEvents int64
	Logger          *slog.Logger
}

type Client struct {
	base            *url.URL
	http            *http.Client
	bootstrapEvents int64
	logger          *slog.Logger
	sink            Sink
}

func New(config Config, sink Sink) (*Client, error) {
	if config.URL == "" {
		config.URL = DefaultURL
	}
	base, err := url.Parse(config.URL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.ForceQuery || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("relay URL must be an HTTP(S) base URL without credentials, query, or fragment")
	}
	base.Host = strings.ToLower(base.Host)
	base.Path = strings.TrimRight(base.Path, "/")
	base.RawPath = strings.TrimRight(base.RawPath, "/")

	if config.BootstrapEvents < 0 {
		return nil, errors.New("relay bootstrap event count must be nonnegative")
	}
	if config.BootstrapEvents == 0 {
		config.BootstrapEvents = DefaultBootstrapEvents
	}
	if config.HTTPClient == nil {
		config.HTTPClient = http.DefaultClient
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	return &Client{base: base, http: config.HTTPClient, bootstrapEvents: config.BootstrapEvents, logger: config.Logger, sink: sink}, nil
}

// URL identifies the relay whose sequence numbers the sink stores.
func (client *Client) URL() string {
	return client.base.String()
}

func (client *Client) endpoint(path string, query url.Values) *url.URL {
	endpoint := client.base.JoinPath(path)
	endpoint.RawQuery = query.Encode()
	return endpoint
}

// Run consumes one relay's stream until cancellation or a cursor conflict.
// Callers should bind the sink to URL before starting Run.
func (client *Client) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	registryDone := make(chan struct{})
	go func() {
		defer close(registryDone)
		client.refreshRegistry(ctx)
	}()
	defer func() {
		cancel()
		<-registryDone
	}()

	var bootstrap *int64
	var bootstrapFloor int64
	delay := time.Second
	for ctx.Err() == nil {
		cursor, err := client.sink.Cursor(ctx)
		if err != nil {
			return fmt.Errorf("load relay cursor: %w", err)
		}
		firstRun := cursor == nil
		if firstRun {
			if bootstrap == nil {
				var boot int64
				var floor int64
				boot, floor, err = client.bootstrapCursor(ctx)
				if err == nil {
					bootstrap, bootstrapFloor = &boot, floor
				}
			}
			cursor = bootstrap
		}
		if err == nil {
			var advanced bool
			advanced, err = client.subscribe(ctx, *cursor, bootstrapFloor, firstRun)
			if advanced {
				delay = time.Second
			}
		}
		if errors.Is(err, ErrInvalidFrame) {
			return fmt.Errorf("relay %s after cursor %d: %w", client.URL(), *cursor, err)
		}
		var frame *streamError
		if errors.As(err, &frame) && frame.Code == "FutureCursor" {
			if !firstRun {
				return fmt.Errorf("relay %s rejected stored cursor %d: %w", client.URL(), *cursor, err)
			}
			bootstrap = nil
		}
		if ctx.Err() == nil {
			client.logger.WarnContext(ctx, "relay stream disconnected", "error", err, "retry_in", delay)
			if wait(ctx, delay) {
				delay = min(2*delay, 30*time.Second)
			}
		}
	}
	return ctx.Err()
}

// bootstrapCursor returns the sequence a fresh database starts from and the
// relay's retention floor, so pre-retention and retained-but-skipped history
// can be distinguished.
func (client *Client) bootstrapCursor(ctx context.Context) (int64, int64, error) {
	var health struct {
		Head  *int64 `json:"head_seq"`
		Floor *int64 `json:"retention_floor"`
	}
	err := client.getJSON(ctx, client.endpoint("/_health", nil), &health)
	if err != nil {
		return 0, 0, fmt.Errorf("read relay retention window: %w", err)
	}
	if health.Head == nil || health.Floor == nil || *health.Head < 0 || *health.Floor < 0 ||
		(*health.Floor > 0 && *health.Floor-1 > *health.Head) {
		return 0, 0, errors.New("invalid relay retention window")
	}
	cursor := max(0, *health.Floor-1, *health.Head-client.bootstrapEvents)
	return cursor, *health.Floor, nil
}

func (client *Client) refreshRegistry(ctx context.Context) {
	for ctx.Err() == nil {
		delay := 10 * time.Minute
		if err := client.loadRegistry(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			client.logger.WarnContext(ctx, "relay registry refresh failed", "error", err)
			delay = 30 * time.Second
		}
		wait(ctx, delay)
	}
}

// loadRegistry collects the full paginated registry. Entries that fail to
// decode are isolated into the snapshot's Invalid list rather than failing
// the whole refresh, so one malformed entry cannot keep the valid majority
// of the snapshot from applying.
func (client *Client) loadRegistry(ctx context.Context) error {
	var snapshot RegistrySnapshot
	query := url.Values{"limit": {"100"}}
	var cursor int64
	for {
		var page struct {
			Labelers []json.RawMessage `json:"labelers"`
			Cursor   *int64            `json:"cursor"`
		}
		if err := client.getJSON(ctx, client.endpoint("/xrpc/community.labeler.sync.getLabelers", query), &page); err != nil {
			return err
		}
		if page.Labelers == nil {
			return errors.New("registry response missing labelers array")
		}
		for _, raw := range page.Labelers {
			var entry Labeler
			if err := json.Unmarshal(raw, &entry); err != nil {
				snapshot.Invalid = append(snapshot.Invalid, InvalidRegistryEntry{
					DID:    probeEntryDID(raw),
					Reason: fmt.Sprintf("malformed registry entry JSON: %v", err),
					Raw:    raw,
				})
				continue
			}
			snapshot.Entries = append(snapshot.Entries, RegistryEntry{Labeler: entry, Raw: raw})
		}
		if page.Cursor == nil {
			return client.sink.ReplaceRegistry(ctx, snapshot)
		}
		if *page.Cursor <= cursor {
			return fmt.Errorf("relay registry cursor did not advance from %d", cursor)
		}
		cursor = *page.Cursor
		query.Set("cursor", strconv.FormatInt(cursor, 10))
	}
}

// probeEntryDID reads just the did field of an otherwise undecodable entry,
// so the store can keep that DID's last known good row.
func probeEntryDID(raw []byte) string {
	var probe struct {
		DID string `json:"did"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return ""
	}
	return probe.DID
}

func (client *Client) getJSON(ctx context.Context, endpoint *url.URL, destination any) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return err
	}
	request.Header.Set("Accept", "application/json")
	response, err := client.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned HTTP %d", endpoint.Path, response.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 2<<20))
	if err := decoder.Decode(destination); err != nil {
		return fmt.Errorf("decode %s: %w", endpoint.Path, err)
	}
	return nil
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
