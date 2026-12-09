// Package pebbledb stores Nostr events and a transactional substring index in Pebble.
package pebbledb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fiatjaf.com/nostr/eventstore/pebbledb/internal/pebblelog"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
)

var (
	ErrClosed             = errors.New("pebbledb: store is closed")
	ErrInvalidTimestamp   = errors.New("pebbledb: negative event timestamp")
	ErrScanBudgetExceeded = errors.New("pebbledb: scan budget exceeded")
	ErrHLLNotEligible     = errors.New("pebbledb: filter is ineligible for NIP-45 HLL")
	ErrIncompatibleFormat = errors.New("pebbledb: incompatible database format")
)

const (
	diskFormatVersion = 4
	maxContentBytes   = 256 << 20

	SyncModeCommit   = "commit"
	SyncModeInterval = "interval"
	SyncModeNone     = "none"
)

// Options configures a store. Only Dir is required. Zero numeric values use
// DefaultOptions. IndexedTags is persisted; nil reuses an existing schema.
type Options struct {
	Dir                      string
	CacheSize                int64
	MemTableSize             uint64
	MaxConcurrentCompactions int
	MaxConcurrentQueries     int
	MaxScanKeys              int
	MaxLimit                 int
	// MaxContentBytes limits new writes. Previously stored bodies remain readable.
	MaxContentBytes int
	IndexedTags     map[string]bool
	WriteGroupMax   int
	SyncMode        string
	SyncInterval    time.Duration
	// SegmentDocs and SegmentBytes bound the input to a segment build.
	SegmentDocs  int
	SegmentBytes int64
	// IndexInterval flushes partially filled segments on quiet relays.
	IndexInterval time.Duration
	// MaxPendingDocs and MaxPendingBytes bound the searchable write backlog.
	MaxPendingDocs  int
	MaxPendingBytes int64
}

func DefaultOptions(dir string) Options {
	return Options{
		Dir:                      dir,
		CacheSize:                128 << 20,
		MemTableSize:             64 << 20,
		MaxConcurrentCompactions: 1,
		MaxConcurrentQueries:     16,
		MaxScanKeys:              500_000,
		MaxLimit:                 1000,
		MaxContentBytes:          16 << 20,
		WriteGroupMax:            512,
		SyncMode:                 SyncModeCommit,
		SyncInterval:             20 * time.Millisecond,
		SegmentDocs:              16_384,
		SegmentBytes:             2 << 20,
		IndexInterval:            2 * time.Second,
		MaxPendingDocs:           16_384,
		MaxPendingBytes:          8 << 20,
	}
}

// HighPerfOptions permits a WAL sync window for installations prioritizing ingest.
func HighPerfOptions(dir string) Options {
	o := DefaultOptions(dir)
	o.CacheSize = 2 << 30
	o.MemTableSize = 128 << 20
	o.MaxConcurrentQueries = 64
	o.MaxConcurrentCompactions = 4
	o.MaxScanKeys = 2_000_000
	o.MaxLimit = 5000
	o.WriteGroupMax = 2048
	o.SyncMode = SyncModeInterval
	return o
}

func defaultValue[T ~int | ~int64 | ~uint64](v, fallback T) T {
	if v == 0 {
		return fallback
	}
	return v
}

func (o *Options) normalize() error {
	d := DefaultOptions(o.Dir)
	o.CacheSize = defaultValue(o.CacheSize, d.CacheSize)
	o.MemTableSize = defaultValue(o.MemTableSize, d.MemTableSize)
	o.MaxConcurrentCompactions = defaultValue(o.MaxConcurrentCompactions, d.MaxConcurrentCompactions)
	o.MaxConcurrentQueries = defaultValue(o.MaxConcurrentQueries, d.MaxConcurrentQueries)
	o.MaxScanKeys = defaultValue(o.MaxScanKeys, d.MaxScanKeys)
	o.MaxLimit = defaultValue(o.MaxLimit, d.MaxLimit)
	o.MaxContentBytes = defaultValue(o.MaxContentBytes, d.MaxContentBytes)
	o.WriteGroupMax = defaultValue(o.WriteGroupMax, d.WriteGroupMax)
	o.SyncInterval = defaultValue(o.SyncInterval, d.SyncInterval)
	o.SegmentDocs = defaultValue(o.SegmentDocs, d.SegmentDocs)
	o.SegmentBytes = defaultValue(o.SegmentBytes, d.SegmentBytes)
	o.IndexInterval = defaultValue(o.IndexInterval, d.IndexInterval)
	o.MaxPendingDocs = defaultValue(o.MaxPendingDocs, d.MaxPendingDocs)
	o.MaxPendingBytes = defaultValue(o.MaxPendingBytes, d.MaxPendingBytes)
	if o.Dir == "" || o.CacheSize < 0 || o.MaxConcurrentCompactions < 1 || o.MaxConcurrentQueries < 1 ||
		o.MaxScanKeys < 1 || o.WriteGroupMax < 1 || o.SyncInterval < 0 || o.SegmentDocs < 1 || o.SegmentBytes < 1 ||
		o.IndexInterval < 0 || o.MaxPendingDocs < 1 || o.MaxPendingBytes < 1 ||
		o.MaxContentBytes < 1 || o.MaxContentBytes > maxContentBytes {
		return errors.New("pebbledb: invalid store options")
	}
	if o.SyncMode == "" {
		o.SyncMode = SyncModeCommit
	}
	switch o.SyncMode {
	case SyncModeCommit, SyncModeInterval, SyncModeNone:
	default:
		return fmt.Errorf("pebbledb: invalid sync mode %q", o.SyncMode)
	}
	o.SegmentDocs = min(o.SegmentDocs, maxSegmentDocs)
	o.SegmentBytes = min(o.SegmentBytes, maxSegmentBytes)
	o.IndexedTags = maps.Clone(o.IndexedTags)
	for name, enabled := range o.IndexedTags {
		if !enabled {
			delete(o.IndexedTags, name)
		}
	}
	return nil
}

type Stats struct {
	EventsStored, EventsDup, EventsDeleted     int64
	Queries, Counts, KeysScanned, EventsLoaded int64
	PendingDocs, PendingBytes                  int64
	IndexError, SyncError                      string
}

type PebbleStore struct {
	opts           Options
	db             *pebble.DB
	dirLock        *pebble.Lock
	commitMu       sync.Mutex
	writes         chan *mutationRequest
	qsem           chan struct{}
	done           chan struct{}
	lifeMu         sync.Mutex
	active         sync.WaitGroup
	workers        sync.WaitGroup
	closeOnce      sync.Once
	closeErr       error
	cancel         context.CancelFunc
	membership     idMembership
	segmentBuilder segmentBuilder
	maintenance    chan struct{}
	wake           chan struct{}
	largeLane      chan struct{}

	pendingMu                    sync.Mutex
	pendingDocs, pendingBytes    int64
	pendingMonths                map[uint64]pendingMonth
	selectedMonth, concurrentMin uint64
	reservedDocs, reservedBytes  int64
	spaceChanged                 chan struct{}
	indexErr, syncErr            error
	walDirty                     atomic.Bool

	stats struct{ stored, dup, deleted, queries, counts, scanned, loaded atomic.Int64 }
}

func OpenDir(dir string) (*PebbleStore, error) { return Open(DefaultOptions(dir)) }

func Open(o Options) (*PebbleStore, error) {
	if err := o.normalize(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(o.Dir, 0755); err != nil {
		return nil, err
	}
	lock, err := pebble.LockDirectory(o.Dir, vfs.Default)
	if err != nil {
		return nil, err
	}
	opened := false
	defer func() {
		if !opened {
			_ = lock.Close()
		}
	}()
	cache := pebble.NewCache(o.CacheSize)
	defer cache.Unref()
	popts := &pebble.Options{
		Cache: cache, Lock: lock, Comparer: pebble.DefaultComparer, Merger: CounterMerger,
		Logger:                     pebblelog.Logger{},
		MemTableSize:               o.MemTableSize,
		MaxOpenFiles:               512,
		WALBytesPerSync:            8 << 20,
		CompactionConcurrencyRange: func() (int, int) { return 1, o.MaxConcurrentCompactions },
	}
	popts.LBaseMaxBytes = 4 << 20
	popts.TargetFileSizes[0] = 16 << 20
	for i := range popts.Levels {
		popts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		if i >= 5 {
			popts.Levels[i].BlockSize = 32 << 10
			popts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.BalancedCompression }
		}
	}
	// Inspect the recorded merger under Pebble's directory lock, before opening
	// the WAL. An attempted v2 -> v3 open must not rewrite the v2 store.
	desc, err := pebble.Peek(o.Dir, vfs.Default)
	if err != nil {
		return nil, err
	}
	if desc.Exists {
		if desc.OptionsFilename == "" {
			return nil, ErrIncompatibleFormat
		}
		b, err := os.ReadFile(desc.OptionsFilename)
		if err != nil {
			return nil, err
		}
		if err = popts.CheckCompatibility(o.Dir, string(b)); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrIncompatibleFormat, err)
		}
	}
	db, err := pebble.Open(o.Dir, popts)
	if err != nil {
		return nil, err
	}
	s := &PebbleStore{
		opts: o, db: db, dirLock: lock,
		done:          make(chan struct{}),
		writes:        make(chan *mutationRequest, o.WriteGroupMax),
		qsem:          make(chan struct{}, o.MaxConcurrentQueries),
		wake:          make(chan struct{}, 1),
		maintenance:   make(chan struct{}, 1),
		largeLane:     make(chan struct{}, 1),
		pendingMonths: make(map[uint64]pendingMonth),
	}
	if err = s.openSchema(); err == nil {
		err = s.recoverLargeStages()
	}
	if err == nil {
		err = s.recoverPending()
	}
	if err == nil {
		err = s.recoverMembership()
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.workers.Go(s.runWriter)
	s.workers.Go(func() { s.indexLoop(ctx) })
	if o.SyncMode == SyncModeInterval {
		s.workers.Go(func() { s.syncLoop(ctx) })
	}
	opened = true
	return s, nil
}

func (s *PebbleStore) openSchema() error {
	type schema struct {
		Version     int
		IndexedTags map[string]bool
	}
	key := []byte("V")
	b, cl, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		// An interrupted first open can leave a pristine DB without its marker.
		it, err := s.db.NewIter(nil)
		if err != nil {
			return err
		}
		occupied := it.First()
		if err := it.Close(); err != nil {
			return err
		}
		if occupied {
			return ErrIncompatibleFormat
		}
		b, err = json.Marshal(schema{diskFormatVersion, s.opts.IndexedTags})
		if err != nil {
			return err
		}
		return s.db.Set(key, b, pebble.Sync)
	}
	if err != nil {
		return err
	}
	defer cl.Close()
	var sc schema
	if err := json.Unmarshal(b, &sc); err != nil || sc.Version != diskFormatVersion {
		return ErrIncompatibleFormat
	}
	if s.opts.IndexedTags != nil && (sc.IndexedTags == nil || !maps.Equal(sc.IndexedTags, s.opts.IndexedTags)) {
		return errors.New("pebbledb: IndexedTags differs from stored schema")
	}
	s.opts.IndexedTags = sc.IndexedTags
	return nil
}

func (s *PebbleStore) indexedTag(name string) bool {
	if s.opts.IndexedTags == nil {
		return len(name) == 1
	}
	return s.opts.IndexedTags[name]
}

func (s *PebbleStore) Options() Options {
	o := s.opts
	o.IndexedTags = maps.Clone(o.IndexedTags)
	return o
}

func (s *PebbleStore) Stats() Stats {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	st := Stats{EventsStored: s.stats.stored.Load(), EventsDup: s.stats.dup.Load(), EventsDeleted: s.stats.deleted.Load(),
		Queries: s.stats.queries.Load(), Counts: s.stats.counts.Load(), KeysScanned: s.stats.scanned.Load(), EventsLoaded: s.stats.loaded.Load(),
		PendingDocs: s.pendingDocs, PendingBytes: s.pendingBytes}
	if s.indexErr != nil {
		st.IndexError = s.indexErr.Error()
	}
	if s.syncErr != nil {
		st.SyncError = s.syncErr.Error()
	}
	return st
}

func (s *PebbleStore) Init(ctx context.Context) error {
	if err := s.enter(); err != nil {
		return err
	}
	defer s.leave()
	return ctx.Err()
}

func (s *PebbleStore) enter() error {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	select {
	case <-s.done:
		return ErrClosed
	default:
	}
	s.active.Add(1)
	return nil
}

func (s *PebbleStore) leave() { s.active.Done() }

func (s *PebbleStore) readSnapshot(ctx context.Context) (*pebble.Snapshot, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := s.enter(); err != nil {
		return nil, nil, err
	}
	select {
	case s.qsem <- struct{}{}:
		snap := s.db.NewSnapshot()
		return snap, func() {
			_ = snap.Close()
			<-s.qsem
			s.leave()
		}, nil
	case <-ctx.Done():
		s.leave()
		return nil, nil, ctx.Err()
	case <-s.done:
		s.leave()
		return nil, nil, ErrClosed
	}
}

func (s *PebbleStore) Metrics() *pebble.Metrics {
	if s.enter() != nil {
		return nil
	}
	defer s.leave()
	return s.db.Metrics()
}

func (s *PebbleStore) writeOptions() *pebble.WriteOptions {
	if s.opts.SyncMode == SyncModeCommit {
		return pebble.Sync
	}
	return pebble.NoSync
}

func (s *PebbleStore) syncLoop(ctx context.Context) {
	t := time.NewTicker(s.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !s.walDirty.Swap(false) {
			continue
		}
		err := s.db.LogData(nil, pebble.Sync)
		if err != nil {
			s.walDirty.Store(true)
		}
		s.pendingMu.Lock()
		s.syncErr = err
		if err != nil {
			s.notifySpace()
		}
		s.pendingMu.Unlock()
	}
}

func (s *PebbleStore) Close() error {
	s.closeOnce.Do(func() {
		s.lifeMu.Lock()
		close(s.done)
		s.cancel()
		s.lifeMu.Unlock()
		s.active.Wait()
		close(s.writes)
		s.workers.Wait()
		if s.opts.SyncMode == SyncModeInterval {
			s.closeErr = s.db.LogData(nil, pebble.Sync)
		}
		s.closeErr = errors.Join(s.closeErr, s.db.Close(), s.dirLock.Close())
	})
	return s.closeErr
}

func (s *PebbleStore) Compact() error {
	ctx := context.Background()
	if err := s.FlushIndex(ctx); err != nil {
		return err
	}
	if err := s.enter(); err != nil {
		return err
	}
	defer s.leave()
	return s.db.Compact(ctx, []byte{0}, []byte{0xff}, true)
}

func foldASCII(text string) string {
	for i := 0; i < len(text); i++ {
		if text[i] >= 'A' && text[i] <= 'Z' {
			var b strings.Builder
			b.Grow(len(text))
			b.WriteString(text[:i])
			for j := i; j < len(text); j++ {
				b.WriteByte(segmentFold(text[j]))
			}
			return b.String()
		}
	}
	return text
}

func containsFolded(text, pattern string) bool {
	if len(pattern) > len(text) {
		return false
	}
	if len(pattern) == 1 {
		b := pattern[0]
		return strings.IndexByte(text, b) >= 0 ||
			(b >= 'a' && b <= 'z' && strings.IndexByte(text, b-32) >= 0)
	}
	// Punctuation and UTF-8 sequences cannot match an ASCII letter.
	// They can search the original bytes directly, even in mixed-case text.
	for i := 0; i < len(pattern); i++ {
		if pattern[i] >= 'a' && pattern[i] <= 'z' {
			return strings.Contains(foldASCII(text), pattern)
		}
	}
	return strings.Contains(text, pattern)
}
