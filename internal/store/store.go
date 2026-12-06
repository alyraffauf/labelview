package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"embed"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/pressly/goose/v3"
	"modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

var (
	ErrInvalidCursor = errors.New("invalid event page cursor")
	ErrInvalidLimit  = errors.New("page limit must be between 1 and 200")
	ErrRelayMismatch = errors.New("database already bound to another relay")
)

// defaultLabelerLimit is the page size used when a labeler query omits one.
const (
	defaultLabelerLimit = 100
	// DefaultCacheSizeMB is the default SQLite page cache size in MiB.
	DefaultCacheSizeMB = 64
	// DefaultReadConns is the default number of concurrent read-only SQLite
	// WAL connections opened for file-backed databases.
	DefaultReadConns = 8
	// readerCacheSizeKB caps each read connection's private page cache at 8 MiB
	// so concurrent readers stay lightweight and share the OS page cache / mmap.
	readerCacheSizeKB = 8192
)

// Options configures SQLite tuning and optional storage fidelity.
type Options struct {
	// CacheSizeMB sets PRAGMA cache_size in MiB for the writer connection.
	// Zero uses DefaultCacheSizeMB.
	CacheSizeMB int
	// ReadConns sets the concurrent read-only WAL connection pool size for
	// file-backed databases. Zero uses DefaultReadConns.
	ReadConns int
	// StoreRawCBOR persists verbatim label CBOR in label_events.raw_cbor.
	StoreRawCBOR bool
	// StoreSignatures persists label cryptographic signatures in
	// label_events.signature.
	StoreSignatures bool
	// StoreQuarantineRaw persists raw CBOR bytes of quarantined relay frames
	// in quarantined_frames.raw. When false, audit metadata (sequence, reason,
	// received_at) is kept with an empty payload and existing raw payloads are
	// cleared on startup.
	StoreQuarantineRaw bool
}

type Store struct {
	db                 *sql.DB
	readDB             *sql.DB
	storeRawCBOR       bool
	storeSignatures    bool
	storeQuarantineRaw bool
	labelerMu          sync.RWMutex
	labelerIDs         map[string]int64
	valueMu            sync.RWMutex
	valueIDs           map[string]int64
	collectionMu       sync.RWMutex
	collectionIDs      map[string]int64
	deactivatedMu      sync.RWMutex
	deactivated        map[string]struct{}
	writeGateMu        sync.Mutex
	writeGateCond      *sync.Cond
	writerBusy         bool
	relayWriters       int
}

type Labeler struct {
	DID             string
	Endpoint        string
	Source          string
	Enabled         bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
	LastUpstreamSeq *int64
	Declarations    []string
}

type LabelerQuery struct {
	// AfterDID resumes the listing strictly after this DID, in DID order.
	AfterDID string
	// Limit selects the page size; zero uses a default page size.
	Limit int
}

type LabelerPage struct {
	Labelers []Labeler
	// NextDID is the DID to resume from; empty when the listing is complete.
	NextDID string
}

type Event struct {
	ID               int64
	Sequence         int64
	UpstreamSequence int64
	BatchPosition    int
	Signature        []byte
	LabelerDID       string
	SubjectURI       string
	SubjectCID       string
	Value            string
	Negated          bool
	CreatedAt        time.Time
	// CreatedKey orders the event by creation time with full fractional
	// precision. Empty derives a nanosecond key from CreatedAt.
	CreatedKey string
	ReceivedAt time.Time
	ExpiresAt  *time.Time
	// RawCBOR is the label's original CBOR encoding as delivered, or nil when
	// the source did not preserve it.
	RawCBOR []byte
}

// ViaRelay and ViaOrigin identify which channel delivered an event: the
// sequenced relay stream, or the labeler's own subscribeLabels backfill.
const (
	ViaRelay  = 0
	ViaOrigin = 1
)

type Service struct {
	LabelerDID string
	Operation  string
	Collection string
	Record     []byte
	// DiscoverOrigin records LabelerDID as a backfill origin atomically
	// inside ApplyFrame when Operation is create or update.
	DiscoverOrigin bool
}

// ServiceEvent is a stored service declaration event.
type ServiceEvent struct {
	Sequence   int64
	LabelerDID string
	Operation  string
	Collection string
	Record     []byte
	ReceivedAt time.Time
}

type Frame struct {
	Sequence   int64
	ReceivedAt time.Time
	Events     []Event
	Labelers   []Labeler
	Service    *Service
	// Quarantine, when non-nil, records this frame in quarantined_frames
	// instead of applying Events or Service while still claiming Sequence
	// and recording Gaps atomically inside ApplyFrames.
	Quarantine *Quarantine
	Gaps       []Gap
}

type Gap struct {
	FromSequence int64
	ToSequence   int64
	Reason       string
	DetectedAt   time.Time
}

// Quarantine durably records one deterministically rejected relay frame so
// the cursor can advance past it without losing the raw bytes or the reason.
type Quarantine struct {
	Sequence   int64
	Reason     string
	Raw        []byte
	ReceivedAt time.Time
	Gaps       []Gap
}

// QuarantinedFrame is one stored quarantine record.
type QuarantinedFrame struct {
	Sequence   int64
	Reason     string
	Raw        []byte
	ReceivedAt time.Time
}

// InvalidRegistryEntry is one registry entry that could not be converted.
// DID is the entry's did field when it could be extracted, for keeping the
// last known good row.
type InvalidRegistryEntry struct {
	DID    string
	Reason string
	Raw    []byte
}

// Delisted is a tombstone: a DID an authoritative registry snapshot removed.
type Delisted struct {
	DID        string
	DelistedAt time.Time
}

// Origin statuses reported by the backfill engine.
const (
	OriginPending         = "pending"
	OriginActive          = "active"
	OriginQuiet           = "quiet"
	OriginBackoff         = "backoff"
	OriginDeferred        = "deferred"
	OriginHistoryStart    = "start"
	OriginHistoryRetained = "retained"
	OriginHistoryUnknown  = "unknown"
)

// Origin is one labeler whose own subscribeLabels stream is backfilled
// independently of the relay mirror.
type Origin struct {
	DID              string
	Endpoint         string
	EndpointSource   string
	Status           string
	Cursor           int64
	LatestSeq        *int64
	EarliestSeq      *int64
	KnownUpstreamSeq *int64
	LabelsApplied    int64
	LabelsDuplicated int64
	RejectedMessages int64
	LastEventAt      time.Time
	LastAttemptAt    time.Time
	Attempts         int64
	LastError        string
	DiscoveredAt     time.Time
	DiscoverySource  string
}

type OriginQuery struct {
	// AfterDID resumes the listing strictly after this DID, in DID order.
	AfterDID string
	// Limit selects the page size; zero uses a default page size.
	Limit int
}

type OriginPage struct {
	Origins []Origin
	// NextDID is the DID to resume from; empty when the listing is complete.
	NextDID string
}

// OriginFrame is one origin subscribeLabels message to apply atomically.
type OriginFrame struct {
	DID        string
	Seq        int64
	Events     []Event
	ReceivedAt time.Time
	// RejectedReason, when non-empty, marks a deterministically malformed
	// message: the origin cursor advances past it and the rejection is
	// counted, but no events are applied.
	RejectedReason string
}

// OriginOutcome records one backfill visit's result.
type OriginOutcome struct {
	Status           string
	Attempts         int64
	LastError        string
	ResolvedEndpoint string
	ResolvedSource   string
}

type State struct {
	Cursor          int64
	LastFrameAt     time.Time
	GapCount        int64
	LastGap         *Gap
	QuarantineCount int64
}

type EventQuery struct {
	// Subject selects labels received by a DID (including its profile record) or a specific record.
	Subject string
	// LabelerDID selects events emitted by one labeler (used by getLabelerEvents).
	LabelerDID string
	// LabelerDIDs optionally filters Subject events to a set of labeler DIDs.
	LabelerDIDs []string
	// Reverse returns events oldest-first instead of newest-first.
	Reverse  bool
	BeforeID int64
	Limit    int
}

type EventPage struct {
	Events       []Event
	NextBeforeID int64
}

var registerSQLiteFuncsOnce sync.Once

func registerSQLiteFuncs() {
	registerSQLiteFuncsOnce.Do(func() {
		sqlite.Fdatasync(true)
		_ = sqlite.RegisterDeterministicScalarFunction(
			"labelview_canonical_hash", 7,
			func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
				var negated bool
				switch v := args[4].(type) {
				case int64:
					negated = v != 0
				case bool:
					negated = v
				}
				return canonicalHash(
					valueAsString(args[0]),
					valueAsString(args[1]),
					valueAsString(args[2]),
					valueAsString(args[3]),
					negated,
					valueAsString(args[5]),
					valueAsString(args[6]),
				), nil
			},
		)
	})
}

// extractSubNano extracts any trimmed fractional-second digits beyond the
// ninth (nanosecond) digit from a creation key. Empty for >=99.9999% of labels.
func extractSubNano(key string) string {
	key = NormalizeCreationKey(key)
	_, frac, ok := strings.Cut(key, ".")
	if !ok || len(frac) <= 9 {
		return ""
	}
	return strings.TrimRight(frac[9:], "0")
}

func valueAsString(v driver.Value) string {
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	default:
		return ""
	}
}

// canonicalHash computes the 16-byte canonical deduplication key for a label.
func canonicalHash(labelerDID, subjectURI, subjectCID, value string, negated bool, createdAt, expiresAt string) []byte {
	hasher := sha256.New()
	writePart := func(s string) {
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(len(s)))
		hasher.Write(length[:])
		hasher.Write([]byte(s))
	}
	writePart(labelerDID)
	writePart(subjectURI)
	writePart(subjectCID)
	writePart(value)
	if negated {
		hasher.Write([]byte{1})
	} else {
		hasher.Write([]byte{0})
	}
	writePart(createdAt)
	writePart(expiresAt)
	sum := hasher.Sum(nil)
	return sum[:16]
}

func Open(ctx context.Context, path string) (*Store, error) {
	return OpenWithOptions(ctx, path, Options{
		CacheSizeMB:        DefaultCacheSizeMB,
		StoreRawCBOR:       true,
		StoreSignatures:    true,
		StoreQuarantineRaw: true,
	})
}

func OpenWithOptions(ctx context.Context, path string, opts Options) (*Store, error) {
	if opts.CacheSizeMB < 0 {
		return nil, errors.New("SQLite cache size must be nonnegative")
	}
	if opts.CacheSizeMB == 0 {
		opts.CacheSizeMB = DefaultCacheSizeMB
	}
	if opts.ReadConns < 0 {
		return nil, errors.New("SQLite read connection count must be nonnegative")
	}
	if opts.ReadConns == 0 {
		opts.ReadConns = DefaultReadConns
	}
	registerSQLiteFuncs()

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open SQLite database: %w", err)
	}

	// Keep write transactions serialized on one writer connection.
	db.SetMaxOpenConns(1)
	if err := migrate(ctx, db, path, opts.CacheSizeMB); err != nil {
		db.Close()
		return nil, err
	}

	// Open a separate read-only WAL pool for file-backed databases so HTTP
	// readers run concurrently and never queue behind relay/backfill writers.
	readDB := db
	if isFileBackedPath(path) {
		absPath, err := filepath.Abs(path)
		if err != nil {
			db.Close()
			return nil, fmt.Errorf("resolve SQLite database path: %w", err)
		}
		readDSN := (&url.URL{
			Scheme: "file",
			Path:   filepath.ToSlash(absPath),
			RawQuery: fmt.Sprintf(
				"mode=ro&_pragma=busy_timeout(5000)&_pragma=query_only(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-%d)&_pragma=mmap_size(268435456)",
				readerCacheSizeKB,
			),
		}).String()
		pool, err := sql.Open("sqlite", readDSN)
		if err != nil {
			db.Close()
			return nil, fmt.Errorf("open SQLite read pool: %w", err)
		}
		pool.SetMaxOpenConns(opts.ReadConns)
		pool.SetMaxIdleConns(opts.ReadConns)
		if err := pool.PingContext(ctx); err != nil {
			pool.Close()
			db.Close()
			return nil, fmt.Errorf("verify SQLite read pool: %w", err)
		}
		readDB = pool
	}

	if !opts.StoreQuarantineRaw {
		started := time.Now()
		res, err := db.ExecContext(ctx, `UPDATE quarantined_frames SET raw = X'' WHERE length(raw) > 0`)
		if err != nil {
			if readDB != db {
				readDB.Close()
			}
			db.Close()
			return nil, fmt.Errorf("prune quarantined frame payloads: %w", err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			slog.Info("pruned quarantined frame payloads", "rows", n, "duration", time.Since(started).Round(time.Millisecond))
		}
	}

	s := &Store{
		db:                 db,
		readDB:             readDB,
		storeRawCBOR:       opts.StoreRawCBOR,
		storeSignatures:    opts.StoreSignatures,
		storeQuarantineRaw: opts.StoreQuarantineRaw,
		labelerIDs:         make(map[string]int64),
		valueIDs:           make(map[string]int64),
		collectionIDs:      make(map[string]int64),
		deactivated:        make(map[string]struct{}),
	}
	s.writeGateCond = sync.NewCond(&s.writeGateMu)
	if err := s.loadDeactivatedAccounts(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func isFileBackedPath(path string) bool {
	return path != "" && path != ":memory:" && !strings.HasPrefix(path, "file:")
}

func migrate(ctx context.Context, db *sql.DB, path string, cacheSizeMB int) error {
	migrations, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return err
	}
	// File-backed databases use temp_store = FILE so large index builds during
	// schema migrations spill merge sorts to disk instead of exhausting RAM.
	// Place temp files alongside the database when SQLITE_TMPDIR is unset so
	// read-only root filesystems stay writable.
	tempStore := "MEMORY"
	var tempDirPragma string
	if path != "" && path != ":memory:" && !strings.HasPrefix(path, "file:") {
		tempStore = "FILE"
		if os.Getenv("SQLITE_TMPDIR") == "" {
			dir := filepath.Dir(path)
			tempDirPragma = fmt.Sprintf("PRAGMA temp_store_directory = '%s'; ", strings.ReplaceAll(dir, "'", "''"))
		}
	}
	var pageCount int64
	if err := db.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pageCount); err == nil && pageCount == 0 {
		// Enable incremental auto_vacuum on brand-new databases so freed pages
		// can be reclaimed without a full offline VACUUM.
		_, _ = db.ExecContext(ctx, `PRAGMA auto_vacuum = INCREMENTAL`)
	}
	pragmas := fmt.Sprintf(
		"%sPRAGMA busy_timeout = 5000; PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; "+
			"PRAGMA temp_store = %s; PRAGMA cache_size = -%d; "+
			"PRAGMA journal_size_limit = 134217728; PRAGMA wal_autocheckpoint = 16000; "+
			"PRAGMA mmap_size = 1073741824",
		tempDirPragma, tempStore, cacheSizeMB*1024,
	)
	if _, err := db.ExecContext(ctx, pragmas); err != nil {
		return fmt.Errorf("configure SQLite database: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, db, migrations)
	if err != nil {
		return fmt.Errorf("create migration provider: %w", err)
	}
	fileBacked := isFileBackedPath(path)
	for {
		res, err := provider.UpByOne(ctx)
		if errors.Is(err, goose.ErrNoNextVersion) {
			break
		}
		if err != nil {
			return fmt.Errorf("migrate SQLite database: %w", err)
		}
		if res != nil && res.Source != nil {
			if fileBacked {
				slog.Info("applied sqlite migration",
					"version", res.Source.Version,
					"path", res.Source.Path,
					"duration", res.Duration.Round(time.Millisecond),
				)
				if _, cpErr := db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); cpErr != nil {
					slog.Warn("wal checkpoint after migration failed", "version", res.Source.Version, "error", cpErr)
				}
			}
		}
	}
	return nil
}

func (s *Store) ensureLabelerID(ctx context.Context, tx *sql.Tx, did string, pending map[string]int64) (int64, error) {
	if did == "" {
		return 0, errors.New("labeler DID is required")
	}
	if id, ok := pending[did]; ok {
		return id, nil
	}
	s.labelerMu.RLock()
	id, ok := s.labelerIDs[did]
	s.labelerMu.RUnlock()
	if ok {
		return id, nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO labeler_ids (did) VALUES (?) ON CONFLICT (did) DO NOTHING`, did); err != nil {
		return 0, fmt.Errorf("intern labeler DID %q: %w", did, err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM labeler_ids WHERE did = ?`, did).Scan(&id); err != nil {
		return 0, fmt.Errorf("lookup labeler ID %q: %w", did, err)
	}
	pending[did] = id
	return id, nil
}

func (s *Store) cacheLabelerIDs(pending map[string]int64) {
	if len(pending) == 0 {
		return
	}
	s.labelerMu.Lock()
	for did, id := range pending {
		s.labelerIDs[did] = id
	}
	s.labelerMu.Unlock()
}

func (s *Store) ensureValueID(ctx context.Context, tx *sql.Tx, value string, pending map[string]int64) (int64, error) {
	if id, ok := pending[value]; ok {
		return id, nil
	}
	s.valueMu.RLock()
	id, ok := s.valueIDs[value]
	s.valueMu.RUnlock()
	if ok {
		return id, nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO label_values (value) VALUES (?) ON CONFLICT (value) DO NOTHING`, value); err != nil {
		return 0, fmt.Errorf("intern label value %q: %w", value, err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM label_values WHERE value = ?`, value).Scan(&id); err != nil {
		return 0, fmt.Errorf("lookup label value ID %q: %w", value, err)
	}
	pending[value] = id
	return id, nil
}

func (s *Store) cacheValueIDs(pending map[string]int64) {
	if len(pending) == 0 {
		return
	}
	s.valueMu.Lock()
	for value, id := range pending {
		s.valueIDs[value] = id
	}
	s.valueMu.Unlock()
}

func (s *Store) ensureCollectionID(ctx context.Context, tx *sql.Tx, nsid string, pending map[string]int64) (int64, error) {
	if id, ok := pending[nsid]; ok {
		return id, nil
	}
	s.collectionMu.RLock()
	id, ok := s.collectionIDs[nsid]
	s.collectionMu.RUnlock()
	if ok {
		return id, nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO record_collections (nsid) VALUES (?) ON CONFLICT (nsid) DO NOTHING`, nsid); err != nil {
		return 0, fmt.Errorf("intern collection %q: %w", nsid, err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM record_collections WHERE nsid = ?`, nsid).Scan(&id); err != nil {
		return 0, fmt.Errorf("lookup collection ID %q: %w", nsid, err)
	}
	pending[nsid] = id
	return id, nil
}

func (s *Store) cacheCollectionIDs(pending map[string]int64) {
	if len(pending) == 0 {
		return
	}
	s.collectionMu.Lock()
	for nsid, id := range pending {
		s.collectionIDs[nsid] = id
	}
	s.collectionMu.Unlock()
}

func (s *Store) lookupLabelerID(ctx context.Context, did string) (int64, bool, error) {
	s.labelerMu.RLock()
	id, ok := s.labelerIDs[did]
	s.labelerMu.RUnlock()
	if ok {
		return id, true, nil
	}
	err := s.readDB.QueryRowContext(ctx, `SELECT id FROM labeler_ids WHERE did = ?`, did).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	s.labelerMu.Lock()
	s.labelerIDs[did] = id
	s.labelerMu.Unlock()
	return id, true, nil
}

func (s *Store) lookupValueID(ctx context.Context, value string) (int64, bool, error) {
	s.valueMu.RLock()
	id, ok := s.valueIDs[value]
	s.valueMu.RUnlock()
	if ok {
		return id, true, nil
	}
	err := s.readDB.QueryRowContext(ctx, `SELECT id FROM label_values WHERE value = ?`, value).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	s.valueMu.Lock()
	s.valueIDs[value] = id
	s.valueMu.Unlock()
	return id, true, nil
}

func (s *Store) lookupCollectionID(ctx context.Context, nsid string) (int64, bool, error) {
	s.collectionMu.RLock()
	id, ok := s.collectionIDs[nsid]
	s.collectionMu.RUnlock()
	if ok {
		return id, true, nil
	}
	err := s.readDB.QueryRowContext(ctx, `SELECT id FROM record_collections WHERE nsid = ?`, nsid).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	s.collectionMu.Lock()
	s.collectionIDs[nsid] = id
	s.collectionMu.Unlock()
	return id, true, nil
}

// beginRelayWrite acquires the single SQLite writer slot with strict priority
// over background backfill and record-enrichment writers. Only one writer ever
// enters database/sql at a time so background goroutines cannot pile up in
// database/sql's FIFO pool queue ahead of the live relay.
func (s *Store) beginRelayWrite(ctx context.Context) (*sql.Tx, func(), error) {
	s.writeGateMu.Lock()
	s.relayWriters++
	if s.writerBusy {
		stop := context.AfterFunc(ctx, func() {
			s.writeGateMu.Lock()
			s.writeGateCond.Broadcast()
			s.writeGateMu.Unlock()
		})
		for s.writerBusy && ctx.Err() == nil {
			s.writeGateCond.Wait()
		}
		stop()
	}
	if ctx.Err() != nil {
		s.relayWriters--
		s.writeGateCond.Broadcast()
		s.writeGateMu.Unlock()
		return nil, nil, ctx.Err()
	}
	s.writerBusy = true
	s.writeGateMu.Unlock()

	done := func() {
		s.writeGateMu.Lock()
		s.writerBusy = false
		s.relayWriters--
		s.writeGateCond.Broadcast()
		s.writeGateMu.Unlock()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		done()
		return nil, nil, err
	}
	return tx, done, nil
}

// beginBackgroundWrite acquires the single SQLite writer slot only when idle
// and no live relay write is waiting or active.
func (s *Store) beginBackgroundWrite(ctx context.Context) (*sql.Tx, func(), error) {
	s.writeGateMu.Lock()
	if s.writerBusy || s.relayWriters > 0 {
		stop := context.AfterFunc(ctx, func() {
			s.writeGateMu.Lock()
			s.writeGateCond.Broadcast()
			s.writeGateMu.Unlock()
		})
		for (s.writerBusy || s.relayWriters > 0) && ctx.Err() == nil {
			s.writeGateCond.Wait()
		}
		stop()
	}
	if ctx.Err() != nil {
		s.writeGateMu.Unlock()
		return nil, nil, ctx.Err()
	}
	s.writerBusy = true
	s.writeGateMu.Unlock()

	done := func() {
		s.writeGateMu.Lock()
		s.writerBusy = false
		s.writeGateCond.Broadcast()
		s.writeGateMu.Unlock()
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		done()
		return nil, nil, err
	}
	return tx, done, nil
}

// Vacuum enables incremental auto_vacuum and compacts the database file,
// reclaiming freelist pages and B-tree slack.
func (s *Store) Vacuum(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `PRAGMA auto_vacuum = INCREMENTAL`); err != nil {
		return fmt.Errorf("enable incremental auto_vacuum: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `VACUUM`); err != nil {
		return fmt.Errorf("vacuum database: %w", err)
	}
	return nil
}

// IncrementalVacuum returns up to pages freelist pages to the filesystem when
// the database has auto_vacuum = INCREMENTAL enabled.
func (s *Store) IncrementalVacuum(ctx context.Context, pages int) error {
	if pages <= 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx, fmt.Sprintf("PRAGMA incremental_vacuum(%d)", pages))
	return err
}

func (s *Store) Close() error {
	var readErr error
	if s.readDB != nil && s.readDB != s.db {
		readErr = s.readDB.Close()
	}
	writeErr := s.db.Close()
	return errors.Join(readErr, writeErr)
}

func (s *Store) BindRelay(ctx context.Context, identity string) error {
	if identity == "" {
		return errors.New("relay identity is required")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE relay_state SET identity = ? WHERE singleton = 1 AND identity IN ('', ?)`,
		identity, identity)
	if err != nil {
		return fmt.Errorf("bind relay: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrRelayMismatch
	}
	return nil
}

// Fixed-width UTC timestamps preserve chronological order in SQLite's text index.
const timestampFormat = "2006-01-02T15:04:05.000000000Z"

// Creation keys order label events by creation time in plain text comparison:
// the UTC timestamp through seconds followed by trimmed fractional-second
// digits (no trailing zeros or 'Z', up to CreationKeyFractionDigits), so
// ordering holds even for fractions beyond Go's nanosecond precision.
const (
	// CreationKeyFractionDigits is the maximum number of fractional digits
	// preserved in a creation key.
	CreationKeyFractionDigits = 30
	// CreationKeyFormat formats a creation key's UTC seconds prefix.
	CreationKeyFormat = "2006-01-02T15:04:05"
	// nanoCreationKeyFormat derives a key when only a parsed time is known.
	nanoCreationKeyFormat = CreationKeyFormat + ".000000000"
)

// creationKeyFromTime derives a compact nanosecond-precision creation key
// without trailing fractional zeros. Callers that still hold the original
// timestamp text should build the key from its fraction digits instead.
func creationKeyFromTime(value time.Time) string {
	return NormalizeCreationKey(value.UTC().Format(nanoCreationKeyFormat))
}

// NormalizeCreationKey strips trailing 'Z', trailing fractional zeros, and any
// trailing '.' so keys stay compact while preserving exact lexicographic
// chronological order (including fractional precision beyond nanoseconds).
func NormalizeCreationKey(key string) string {
	key = strings.TrimSuffix(key, "Z")
	if strings.ContainsRune(key, '.') {
		key = strings.TrimRight(key, "0")
		key = strings.TrimSuffix(key, ".")
	}
	return key
}

// formatCreationKey reconstructs a normalized UTC creation key from integer
// seconds, nanoseconds, and any trimmed sub-nanosecond digits.
func formatCreationKey(sec, nsec int64, sub string) string {
	base := time.Unix(sec, 0).UTC().Format(CreationKeyFormat)
	if nsec == 0 && sub == "" {
		return base
	}
	frac := strings.TrimRight(fmt.Sprintf("%09d", nsec)+sub, "0")
	if frac == "" {
		return base
	}
	return base + "." + frac
}

// parseCreationKey splits a normalized UTC creation key (with or without
// trailing 'Z') into Unix seconds, nanoseconds, and sub-nanosecond tail.
func parseCreationKey(key string) (sec, nsec int64, sub string, ok bool) {
	key = NormalizeCreationKey(key)
	if key == "" {
		return 0, 0, "", false
	}
	base, frac, hasFrac := strings.Cut(key, ".")
	t, err := time.Parse(CreationKeyFormat, base)
	if err != nil {
		return 0, 0, "", false
	}
	sec = t.UTC().Unix()
	if !hasFrac || frac == "" {
		return sec, 0, "", true
	}
	nanoPart := frac
	if len(nanoPart) > 9 {
		sub = strings.TrimRight(nanoPart[9:], "0")
		nanoPart = nanoPart[:9]
	}
	for len(nanoPart) < 9 {
		nanoPart += "0"
	}
	for i := range 9 {
		c := nanoPart[i]
		if c < '0' || c > '9' {
			return 0, 0, "", false
		}
		nsec = nsec*10 + int64(c-'0')
	}
	return sec, nsec, sub, true
}

func encodeTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(timestampFormat)
}

func decodeTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	return time.Parse(timestampFormat, value)
}
