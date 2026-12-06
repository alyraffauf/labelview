// Package recordindex enriches labeled AT Protocol records across any lexicon
// using Slingshot's blue.microcosm.repo.getRecordByUri endpoint. Records are
// already queryable immediately on label ingest; this background worker fills
// in live CIDs, optional record creation timestamps, and confirmed deletion
// state.
package recordindex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/labelutil"
	"labelview/internal/store"
)

const (
	DefaultURL     = "https://slingshot.aly.town"
	DefaultWorkers = 8
)

type Index struct {
	endpoint   string
	workers    int
	db         *store.Store
	http       *http.Client
	logger     *slog.Logger
	errorDelay time.Duration
}

func New(origin string, db *store.Store, logger *slog.Logger) (*Index, error) {
	return NewWithWorkers(origin, DefaultWorkers, db, logger)
}

func NewWithWorkers(origin string, workers int, db *store.Store, logger *slog.Logger) (*Index, error) {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("record resolver must be an HTTP(S) origin")
	}
	if workers < 0 {
		return nil, errors.New("record worker count must be nonnegative")
	}
	if workers == 0 {
		workers = DefaultWorkers
	}
	if logger == nil {
		logger = slog.Default()
	}
	u.Path = "/xrpc/blue.microcosm.repo.getRecordByUri"
	transport := &http.Transport{
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        workers * 2,
		MaxIdleConnsPerHost: workers * 2,
		IdleConnTimeout:     90 * time.Second,
	}
	return &Index{
		endpoint:   u.String(),
		workers:    workers,
		db:         db,
		http:       &http.Client{Timeout: 15 * time.Second, Transport: transport},
		logger:     logger,
		errorDelay: 5 * time.Second,
	}, nil
}

// Run processes due record lookups in batches with bounded concurrency,
// committing each batch in one SQLite transaction. A completely failed batch
// backs off briefly so a resolver outage does not spin through the backlog.
func (i *Index) Run(ctx context.Context) {
	batchSize := i.workers * 2
	for ctx.Err() == nil {
		delay := time.Second
		uris, err := i.db.DueRecords(ctx, time.Now(), batchSize)
		if err == nil && len(uris) > 0 {
			results := make([]store.RecordLookupResult, len(uris))
			errs := make([]error, len(uris))
			sem := make(chan struct{}, i.workers)
			var wg sync.WaitGroup
			for idx, uri := range uris {
				sem <- struct{}{}
				wg.Go(func() {
					defer func() { <-sem }()
					res, lookupErr := i.lookup(ctx, uri)
					if lookupErr != nil {
						res = store.RecordLookupResult{
							URI:    uri,
							Status: store.RecordLookupTransient,
							Next:   time.Now().Add(10 * time.Minute),
						}
					} else {
						res.URI = uri
						res.Next = time.Now().Add(24 * time.Hour)
					}
					results[idx] = res
					errs[idx] = lookupErr
				})
			}
			wg.Wait()
			if ctx.Err() != nil {
				return
			}
			if dbErr := i.db.SaveRecordLookups(ctx, results); dbErr != nil {
				err = dbErr
			} else {
				var firstErr error
				failedCount := 0
				for _, lookupErr := range errs {
					if lookupErr != nil {
						failedCount++
						if firstErr == nil {
							firstErr = lookupErr
						}
					}
				}
				if failedCount == len(uris) {
					err = firstErr
				} else if len(uris) == batchSize {
					delay = 0
				} else {
					delay = 100 * time.Millisecond
				}
			}
		}
		if err != nil && ctx.Err() == nil {
			i.logger.WarnContext(ctx, "record metadata lookup delayed", "error", err)
			delay = i.errorDelay
		}
		if delay == 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func isDeactivatedRepo(statusCode int, xrpcError, message string) bool {
	if statusCode != http.StatusBadRequest && statusCode != http.StatusNotFound {
		return false
	}
	if xrpcError == "RepoDeactivated" {
		return true
	}
	return xrpcError == "InvalidRequest" && strings.Contains(strings.ToLower(message), "deactivated")
}

func isPermanentMiss(statusCode int, xrpcError, message string) bool {
	if statusCode != http.StatusBadRequest && statusCode != http.StatusNotFound {
		return false
	}
	switch xrpcError {
	case "RecordNotFound", "RepoNotFound", "RepoTakendown":
		return true
	case "InvalidRequest":
		lower := strings.ToLower(message)
		for _, needle := range []string{
			"could not find repo",
			"could not locate record",
			"takendown",
			"failed to get did doc",
			"invalid did",
		} {
			if strings.Contains(lower, needle) {
				return true
			}
		}
	}
	return false
}

// tidSortKey derives a normalized creation key when rkey is a valid ATProto TID
// and the record itself does not carry a createdAt timestamp.
func tidSortKey(rkey string) string {
	tid, err := syntax.ParseTID(rkey)
	if err != nil {
		return ""
	}
	t := tid.Time().UTC()
	if t.Year() < 2000 || t.Year() > 2100 {
		return ""
	}
	return store.NormalizeCreationKey(t.Format(store.CreationKeyFormat + ".000000"))
}

func (i *Index) lookup(ctx context.Context, uri string) (store.RecordLookupResult, error) {
	parsed, err := syntax.ParseATURI(uri)
	if err != nil || !parsed.Authority().IsDID() || parsed.Collection() == "" || parsed.RecordKey() == "" {
		return store.RecordLookupResult{Status: store.RecordLookupDeleted}, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, i.endpoint+"?"+url.Values{"at_uri": {uri}}.Encode(), nil)
	if err != nil {
		return store.RecordLookupResult{}, err
	}
	resp, err := i.http.Do(req)
	if err != nil {
		return store.RecordLookupResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		var failure struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&failure)
		if isDeactivatedRepo(resp.StatusCode, failure.Error, failure.Message) {
			return store.RecordLookupResult{Status: store.RecordLookupTransient}, nil
		}
		if isPermanentMiss(resp.StatusCode, failure.Error, failure.Message) {
			return store.RecordLookupResult{Status: store.RecordLookupDeleted}, nil
		}
		if failure.Message != "" {
			return store.RecordLookupResult{}, fmt.Errorf("record lookup HTTP %d: %s (%s)", resp.StatusCode, failure.Error, failure.Message)
		}
		return store.RecordLookupResult{}, fmt.Errorf("record lookup HTTP %d: %s", resp.StatusCode, failure.Error)
	}

	var record struct {
		URI   string          `json:"uri"`
		CID   string          `json:"cid"`
		Value json.RawMessage `json:"value"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&record); err != nil {
		return store.RecordLookupResult{}, err
	}
	if record.URI != uri {
		return store.RecordLookupResult{}, errors.New("record lookup returned a different URI")
	}
	if _, err := syntax.ParseCID(record.CID); err != nil {
		return store.RecordLookupResult{}, err
	}

	var createdAt string
	if len(record.Value) > 0 {
		var meta struct {
			CreatedAt string `json:"createdAt"`
		}
		if json.Unmarshal(record.Value, &meta) == nil && meta.CreatedAt != "" {
			if instant, fraction, err := labelutil.ParseTimestamp(meta.CreatedAt); err == nil {
				createdAt = labelutil.CreationKey(instant, fraction)
			}
		}
	}
	sortKey := createdAt
	if sortKey == "" {
		sortKey = tidSortKey(parsed.RecordKey().String())
	}
	return store.RecordLookupResult{
		Status:    store.RecordLookupLive,
		CID:       record.CID,
		CreatedAt: createdAt,
		SortKey:   sortKey,
	}, nil
}
