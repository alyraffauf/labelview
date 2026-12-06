// Command labelview mirrors the community labeler relay into SQLite, serves
// a public read-only HTTP API over the stored labels, and backfills label
// history from each labeler's own stream beyond the relay's retention window.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"labelview/internal/app"
	"labelview/internal/jetstream"
	"labelview/internal/origin"
	"labelview/internal/recordindex"
	"labelview/internal/relay"
	"labelview/internal/store"
)

func main() {
	config := app.Config{}
	var collections string
	flag.StringVar(&config.RelayURL, "relay-url", envString("LABELVIEW_RELAY_URL", relay.DefaultURL),
		"community labeler relay base URL")
	flag.StringVar(&config.DatabasePath, "db", envString("LABELVIEW_DB", app.DefaultDatabasePath),
		"SQLite database path")
	flag.StringVar(&config.Addr, "addr", envString("LABELVIEW_ADDR", app.DefaultAddr),
		"HTTP listen address")
	flag.Int64Var(&config.BootstrapEvents, "bootstrap-events", envInt64("LABELVIEW_BOOTSTRAP_EVENTS", 0),
		"maximum events replayed on a fresh database (0 uses the relay default)")
	flag.BoolVar(&config.BackfillEnabled, "backfill", envBool("LABELVIEW_BACKFILL", true),
		"backfill label history from each labeler's own stream")
	flag.IntVar(&config.BackfillWorkers, "backfill-workers", envInt("LABELVIEW_BACKFILL_WORKERS", origin.DefaultWorkers),
		"concurrent labeler streams for backfill")
	flag.IntVar(&config.BackfillMaxOrigins, "backfill-max-origins", envInt("LABELVIEW_BACKFILL_MAX_ORIGINS", 0),
		"backfill at most N discovered labelers in DID order (0 = all)")
	flag.DurationVar(&config.BackfillIdleTimeout, "backfill-idle",
		envDuration("LABELVIEW_BACKFILL_IDLE", origin.DefaultIdleTimeout),
		"how long a quiet labeler stream holds a backfill worker")
	flag.DurationVar(&config.BackfillVisitTimeout, "backfill-visit",
		envDuration("LABELVIEW_BACKFILL_VISIT", origin.DefaultVisitTimeout),
		"maximum time an active labeler stream holds a backfill worker before yielding")
	flag.DurationVar(&config.BackfillRevisit, "backfill-revisit",
		envDuration("LABELVIEW_BACKFILL_REVISIT", origin.DefaultRevisitInterval),
		"how often a quiet labeler stream is revisited")
	flag.StringVar(&collections, "backfill-collections",
		envString("LABELVIEW_BACKFILL_COLLECTIONS", app.DefaultBackfillCollections),
		"comma-separated declaration collections that mark backfill origins")
	flag.StringVar(&config.DIDResolverURL, "did-resolver",
		envString("LABELVIEW_DID_RESOLVER", origin.DefaultDIDResolver),
		"PLC directory base URL serving DID documents at /{did} (used when -slingshot-url is unset)")
	flag.StringVar(&config.SlingshotURL, "slingshot-url",
		envString("LABELVIEW_SLINGSHOT_URL", ""),
		"Slingshot base URL for DID service resolution via com.bad-example.identity.resolveService")
	flag.StringVar(&config.RecordResolverURL, "record-resolver",
		envString("LABELVIEW_RECORD_RESOLVER", recordindex.DefaultURL),
		"Slingshot origin for labeled record metadata enrichment (empty disables)")
	flag.StringVar(&config.JetstreamURL, "jetstream-url",
		envString("LABELVIEW_JETSTREAM_URL", jetstream.DefaultURL),
		"Jetstream WebSocket subscribe URL for account deletion/deactivation tracking (empty disables)")
	flag.IntVar(&config.RecordWorkers, "record-workers",
		envInt("LABELVIEW_RECORD_WORKERS", recordindex.DefaultWorkers),
		"concurrent labeled record metadata lookups")
	flag.IntVar(&config.SQLiteCacheMB, "sqlite-cache-mb", envInt("LABELVIEW_SQLITE_CACHE_MB", store.DefaultCacheSizeMB),
		"SQLite page cache size in MiB")
	flag.IntVar(&config.SQLiteReadConns, "sqlite-read-conns", envInt("LABELVIEW_SQLITE_READ_CONNS", store.DefaultReadConns),
		"concurrent read-only SQLite WAL connections for file-backed databases")
	var storeRawCBOR, storeSignatures, storeQuarantineRaw bool
	flag.BoolVar(&storeRawCBOR, "store-raw-cbor", envBool("LABELVIEW_STORE_RAW_CBOR", true),
		"store verbatim label CBOR bytes in label_events.raw_cbor")
	flag.BoolVar(&storeSignatures, "store-signatures", envBool("LABELVIEW_STORE_SIGNATURES", true),
		"store label cryptographic signatures in label_events.signature")
	flag.BoolVar(&storeQuarantineRaw, "store-quarantine-raw", envBool("LABELVIEW_STORE_QUARANTINE_RAW", true),
		"store raw CBOR payloads in quarantined_frames.raw")
	vacuumDB := flag.Bool("vacuum", false, "enable incremental auto_vacuum, run VACUUM on the database, and exit")
	reindexRecords := flag.Bool("reindex-records", false, "requeue all indexed record metadata in the selected database and exit")
	reindexRepo := flag.String("reindex-repo", "", "requeue record metadata for this repository DID and exit")
	flag.Parse()
	config.OmitRawCBOR = !storeRawCBOR
	config.OmitSignatures = !storeSignatures
	config.OmitQuarantineRaw = !storeQuarantineRaw
	if *reindexRepo != "" {
		if _, err := syntax.ParseDID(*reindexRepo); err != nil {
			slog.Error("invalid reindex repo DID", "error", err)
			os.Exit(2)
		}
	}
	config.BackfillCollections = splitCollections(collections)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *vacuumDB {
		db, err := store.OpenWithOptions(ctx, config.DatabasePath, store.Options{
			CacheSizeMB:        config.SQLiteCacheMB,
			ReadConns:          1,
			StoreRawCBOR:       storeRawCBOR,
			StoreSignatures:    storeSignatures,
			StoreQuarantineRaw: storeQuarantineRaw,
		})
		if err == nil {
			err = db.Vacuum(ctx)
			err = errors.Join(err, db.Close())
			if err == nil {
				slog.Info("database vacuum complete", "database", config.DatabasePath)
				return
			}
		}
		slog.Error("vacuum database", "error", err)
		os.Exit(1)
	}

	if *reindexRecords || *reindexRepo != "" {
		db, err := store.Open(ctx, config.DatabasePath)
		if err == nil {
			var count int64
			count, err = db.RequeueRecords(ctx, *reindexRepo)
			err = errors.Join(err, db.Close())
			if err == nil {
				slog.Info("record metadata queued", "records", count)
				return
			}
		}
		slog.Error("requeue record metadata", "error", err)
		os.Exit(1)
	}

	if err := app.Run(ctx, config); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("labelview stopped", "error", err)
		os.Exit(1)
	}
}

func splitCollections(raw string) []string {
	var result []string
	for _, collection := range strings.Split(raw, ",") {
		if collection = strings.TrimSpace(collection); collection != "" {
			result = append(result, collection)
		}
	}
	return result
}

// envString returns the named variable or fallback when unset or empty.
func envString(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

// envBool parses the named variable or returns fallback when unset or empty.
func envBool(name string, fallback bool) bool {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		slog.Error("invalid environment variable", "name", name, "value", value)
		os.Exit(2)
	}
	return parsed
}

// envInt64 parses the named variable or returns fallback when unset or empty.
func envInt64(name string, fallback int64) int64 {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		slog.Error("invalid environment variable", "name", name, "value", value)
		os.Exit(2)
	}
	return parsed
}

// envInt parses the named variable or returns fallback when unset or empty.
func envInt(name string, fallback int) int {
	return int(envInt64(name, int64(fallback)))
}

// envDuration parses the named variable or returns fallback when unset or empty.
func envDuration(name string, fallback time.Duration) time.Duration {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		slog.Error("invalid environment variable", "name", name, "value", value)
		os.Exit(2)
	}
	return parsed
}
