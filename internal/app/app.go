// Package app wires the community labeler relay consumer, the SQLite store,
// the origin backfill engine, and the public HTTP API into the labelview
// service.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/httpapi"
	"labelview/internal/jetstream"
	"labelview/internal/origin"
	"labelview/internal/recordindex"
	"labelview/internal/relay"
	"labelview/internal/store"
)

const (
	// DefaultDatabasePath is the SQLite file used when none is configured.
	DefaultDatabasePath = "labelview.db"
	// DefaultAddr is the HTTP listen address used when Listener is nil.
	DefaultAddr = ":8080"
	// DefaultBackfillCollections is the declaration collection inventory:
	// service declarations in these collections make the declaring DID a
	// backfill origin.
	DefaultBackfillCollections = "app.bsky.labeler.service"
	// shutdownTimeout bounds the HTTP drain during graceful shutdown.
	shutdownTimeout = 10 * time.Second
)

// Config controls one labelview run.
type Config struct {
	// RecordResolverURL is the Slingshot origin used to enrich labeled record
	// metadata via blue.microcosm.repo.getRecordByUri. Empty disables
	// background record enrichment.
	RecordResolverURL string
	// JetstreamURL is the Jetstream WebSocket subscribe endpoint used to follow
	// AT Protocol account deletion and deactivation/reactivation notices. Empty
	// disables Jetstream account lifecycle tracking.
	JetstreamURL string
	// RelayURL is the community labeler relay base URL. Empty uses
	// relay.DefaultURL.
	RelayURL string
	// DatabasePath is the SQLite database file. Empty uses
	// DefaultDatabasePath.
	DatabasePath string
	// Addr is the HTTP listen address used when Listener is nil. Empty
	// uses DefaultAddr.
	Addr string
	// Listener, when set, is served instead of dialing Addr.
	Listener net.Listener
	// BootstrapEvents limits the initial replay by distance from the relay
	// head on a fresh database. Zero uses the relay client's default.
	BootstrapEvents int64
	// BackfillEnabled runs the origin backfill engine. Origins are
	// discovered and recorded either way.
	BackfillEnabled bool
	// BackfillWorkers bounds concurrent origin visits.
	BackfillWorkers int
	// BackfillMaxOrigins limits backfill to the first N discovered origins
	// in DID order (zero visits all); it exists to bound rollout traffic.
	BackfillMaxOrigins int
	// BackfillIdleTimeout releases a worker from a quiet origin stream.
	BackfillIdleTimeout time.Duration
	// BackfillVisitTimeout bounds one active origin visit so nonstop streams
	// yield their worker slot to other origins.
	BackfillVisitTimeout time.Duration
	// BackfillRevisit is how soon a released origin is visited again.
	BackfillRevisit time.Duration
	// BackfillCollections is the declaration collection inventory.
	BackfillCollections []string
	// DIDResolverURL resolves did:plc documents for backfill endpoints when
	// SlingshotURL is empty.
	DIDResolverURL string
	// SlingshotURL resolves did:plc and did:web labeler endpoints via a
	// Slingshot instance's com.bad-example.identity.resolveService endpoint.
	SlingshotURL string
	// RecordWorkers bounds concurrent labeled-record metadata lookups.
	RecordWorkers int
	// SQLiteCacheMB sets the SQLite page cache size in MiB. Zero uses
	// store.DefaultCacheSizeMB.
	SQLiteCacheMB int
	// SQLiteReadConns sets the concurrent read-only SQLite WAL connection pool
	// size for file-backed databases. Zero uses store.DefaultReadConns.
	SQLiteReadConns int
	// OmitRawCBOR skips persisting verbatim label CBOR in label_events.raw_cbor
	// to reduce database size when raw CBOR archival is not needed.
	OmitRawCBOR bool
	// OmitSignatures skips persisting label signatures in label_events.signature
	// to reduce database size when cryptographic signature archival is not needed.
	OmitSignatures bool
	// OmitQuarantineRaw skips persisting raw CBOR payloads in
	// quarantined_frames.raw (and clears existing payloads on startup) while
	// keeping quarantine sequence/reason audit rows intact.
	OmitQuarantineRaw bool
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// Run opens the database, binds it to the normalized relay identity, consumes
// the relay stream, runs the origin backfill engine, and serves the public
// API until ctx is canceled or the relay consumer or HTTP server fails. Run
// returns nil after a graceful shutdown; any other error means the run must
// not be silently restarted, since the relay cursor and the database can
// disagree. Backfill engine failures are logged and do not stop the relay
// mirror.
func Run(ctx context.Context, config Config) error {
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	databasePath := config.DatabasePath
	if databasePath == "" {
		databasePath = DefaultDatabasePath
	}
	addr := config.Addr
	if addr == "" {
		addr = DefaultAddr
	}

	db, err := store.OpenWithOptions(ctx, databasePath, store.Options{
		CacheSizeMB:        config.SQLiteCacheMB,
		ReadConns:          config.SQLiteReadConns,
		StoreRawCBOR:       !config.OmitRawCBOR,
		StoreSignatures:    !config.OmitSignatures,
		StoreQuarantineRaw: !config.OmitQuarantineRaw,
	})
	if err != nil {
		return err
	}

	var recordIndex *recordindex.Index
	if config.RecordResolverURL != "" {
		recordIndex, err = recordindex.NewWithWorkers(config.RecordResolverURL, config.RecordWorkers, db, logger)
		if err != nil {
			if closeErr := db.Close(); closeErr != nil {
				logger.WarnContext(ctx, "close database after failed setup", "error", closeErr)
			}
			return err
		}
	}

	var accountLifecycle *jetstream.Consumer
	if config.JetstreamURL != "" {
		accountLifecycle, err = jetstream.New(config.JetstreamURL, db, logger)
		if err != nil {
			if closeErr := db.Close(); closeErr != nil {
				logger.WarnContext(ctx, "close database after failed setup", "error", closeErr)
			}
			return err
		}
	}

	collections, err := parseBackfillCollections(config.BackfillCollections)
	if err != nil {
		if closeErr := db.Close(); closeErr != nil {
			logger.WarnContext(ctx, "close database after failed setup", "error", closeErr)
		}
		return err
	}
	var backfillEngine *origin.Engine
	var gapRepair gapEnqueuer
	if config.BackfillEnabled {
		backfillEngine, err = origin.New(origin.Config{
			Workers:         config.BackfillWorkers,
			MaxOrigins:      config.BackfillMaxOrigins,
			IdleTimeout:     config.BackfillIdleTimeout,
			VisitTimeout:    config.BackfillVisitTimeout,
			RevisitInterval: config.BackfillRevisit,
			DIDResolver:     config.DIDResolverURL,
			SlingshotURL:    config.SlingshotURL,
			Logger:          logger,
		}, db)
		if err != nil {
			if closeErr := db.Close(); closeErr != nil {
				logger.WarnContext(ctx, "close database after failed backfill setup", "error", closeErr)
			}
			return fmt.Errorf("configure origin backfill: %w", err)
		}
		gapRepair = backfillEngine
	}
	relaySink := sink{
		store:       db,
		collections: collections,
		logger:      logger,
		upstream:    newUpstreamTracker(),
		gapRepair:   gapRepair,
	}
	client, err := relay.New(relay.Config{
		URL:             config.RelayURL,
		BootstrapEvents: config.BootstrapEvents,
		Logger:          logger,
	}, relaySink)
	if err != nil {
		if closeErr := db.Close(); closeErr != nil {
			logger.WarnContext(ctx, "close database after failed setup", "error", closeErr)
		}
		return err
	}
	// Bind the database to the relay identity before consuming so sequence
	// numbers from another relay can never resume this cursor.
	if err := db.BindRelay(ctx, client.URL()); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			logger.WarnContext(ctx, "close database after failed relay binding", "error", closeErr)
		}
		return fmt.Errorf("bind database to relay %s: %w", client.URL(), err)
	}

	listener := config.Listener
	if listener == nil {
		listener, err = net.Listen("tcp", addr)
		if err != nil {
			if closeErr := db.Close(); closeErr != nil {
				logger.WarnContext(ctx, "close database after failed listen", "error", closeErr)
			}
			return fmt.Errorf("listen on %s: %w", addr, err)
		}
	}
	if config.SlingshotURL != "" {
		logger.InfoContext(ctx, "labelview serving", "relay", client.URL(), "database", databasePath,
			"addr", listener.Addr().String(), "slingshot", config.SlingshotURL)
	} else {
		logger.InfoContext(ctx, "labelview serving", "relay", client.URL(), "database", databasePath,
			"addr", listener.Addr().String())
	}

	server := &http.Server{
		Handler:           httpapi.New(db),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	recordDone := make(chan struct{})
	go func() {
		defer close(recordDone)
		if recordIndex != nil {
			recordIndex.Run(runCtx)
		}
	}()
	jetstreamDone := make(chan struct{})
	go func() {
		defer close(jetstreamDone)
		if accountLifecycle != nil {
			accountLifecycle.Run(runCtx)
		}
	}()
	relayDone := make(chan error, 1)
	go func() { relayDone <- client.Run(runCtx) }()
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()

	// The backfill engine is independent of the relay mirror: it consumes
	// each labeler's own stream at its own durable cursors and never touches
	// the relay cursor. Its runtime failure is logged, not fatal.
	var backfillDone chan struct{}
	if backfillEngine != nil {
		backfillDone = make(chan struct{})
		go func() {
			defer close(backfillDone)
			if err := backfillEngine.Run(runCtx); err != nil && runCtx.Err() == nil {
				logger.WarnContext(ctx, "origin backfill stopped", "error", err)
			}
		}()
	}

	var runErr error
	var relayReturned, serveReturned bool
	select {
	case err := <-relayDone:
		relayReturned = true
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) {
			runErr = fmt.Errorf("relay stream stopped: %w", err)
		}
	case err := <-serveDone:
		serveReturned = true
		if ctx.Err() == nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("http server stopped: %w", err)
		}
	case <-ctx.Done():
	}

	// Cancel background consumers (relay and origin backfill) unconditionally
	// before waiting for them, so a fatal relay or HTTP failure never hangs
	// waiting on backfill.
	cancel()

	// Stop accepting connections and give in-flight requests time to finish.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.WarnContext(ctx, "http server shutdown incomplete", "error", err)
	}

	// Wait for the relay consumer and backfill workers to release the database
	// before closing it.
	if !relayReturned {
		if err := <-relayDone; ctx.Err() == nil && !errors.Is(err, context.Canceled) && runErr == nil {
			runErr = fmt.Errorf("relay stream stopped: %w", err)
		}
	}
	if !serveReturned {
		<-serveDone
	}
	if backfillDone != nil {
		<-backfillDone
	}
	<-jetstreamDone
	<-recordDone
	if err := db.Close(); runErr == nil {
		runErr = err
	}
	return runErr
}

func parseBackfillCollections(raw []string) ([]string, error) {
	candidates := raw
	if len(candidates) == 0 {
		candidates = strings.Split(DefaultBackfillCollections, ",")
	}
	result := make([]string, 0, len(candidates))
	for _, entry := range candidates {
		collection := strings.TrimSpace(entry)
		if collection == "" {
			continue
		}
		if _, err := syntax.ParseNSID(collection); err != nil {
			return nil, fmt.Errorf("invalid backfill collection NSID %q: %w", collection, err)
		}
		result = append(result, collection)
	}
	if len(result) == 0 {
		return parseBackfillCollections(nil)
	}
	return result, nil
}
