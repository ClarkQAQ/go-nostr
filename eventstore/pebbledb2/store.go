package pebbledb

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore/codec/betterbinary"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
)

// Options configures a PebbleStore. The zero value is valid and targets a
// 2-core / 2GB-RAM node (see DefaultOptions).
type Options struct {
	// Dir is the data directory. Required.
	Dir string

	// CacheSize is the Pebble block cache size in bytes. Default 128 MiB.
	CacheSize int64

	// MemTableSize in bytes. Default 32 MiB. Total memtable memory is
	// capped at 2x this value.
	MemTableSize uint64

	// WALSync controls durability of each committed write group.
	// true  -> fsync per group (survives OS crash)
	// false -> fsync in background (survives process crash, may lose the
	//          last write group on OS crash; much higher ingest rate)
	// Default true.
	WALSync bool

	// MaxLimit caps the per-filter limit. A filter with limit=0 or
	// limit>MaxLimit is clamped to MaxLimit. Default 1000. 0 disables
	// clamping (dangerous on a public relay).
	MaxLimit int

	// MaxConcurrentQueries bounds how many queries scan the store at the
	// same time; the rest queue. Protects the block cache and iterators
	// on small machines. Default 16.
	MaxConcurrentQueries int

	// MaxScanKeys bounds how many index keys a single Query/Count call may
	// step through before it is aborted with ErrScanBudgetExceeded.
	// Default 500000.
	MaxScanKeys int

	// WriteGroupMax and WriteGroupInterval control group commit:
	// incoming writes accumulate until either is hit, then commit in one
	// batch with a single WAL fsync. Defaults 512 / 2ms.
	WriteGroupMax      int
	WriteGroupInterval time.Duration

	// IndexedTags decides which tag names get a 't' index entry.
	// nil means "all single-letter tag names" (NIP-01 convention).
	IndexedTags map[string]bool

	// MaxConcurrentCompactions caps background compactions.
	// Default 1 (leave a core for queries on a 2C2G box).
	MaxConcurrentCompactions int

	// WriterShards is the number of independent group-commit writers. Each
	// shard owns a disjoint slice of the mutation key space, so the CPU work
	// of a write (key building, batch assembly) runs on several cores.
	//
	// Sharding also splits write groups, and a group is what one fsync
	// amortizes over, so durable throughput is bounded by
	// group-size / fsync-latency. Where fragmenting groups costs more than
	// the extra cores return depends entirely on how expensive one sync is,
	// so 0 (the default) picks the count from the volume itself:
	//
	//	SyncModeCommit             probe the volume's fsync cost; commit to a
	//	                           single shard when syncs are expensive
	//	                           (>= fsyncProbeThreshold), all cores when
	//	                           they are cheap
	//	SyncModeInterval/None      min(32, GOMAXPROCS): nothing is synced per
	//	                           commit, so groups can stay small
	//
	// Measured on a 32-core box: with 5.2ms syncs, 1 shard sustains 22.7k
	// ev/s against 16.3k at 32 shards; on tmpfs, where a commit costs
	// microseconds, 32 shards sustain 295k ev/s against 42k at one.
	WriterShards int

	// SyncMode selects WAL durability:
	//
	//	""          derive from WALSync (true -> SyncModeCommit)
	//	"commit"    fsync every committed group (default; survives an OS crash)
	//	"interval"  no per-commit fsync, the WAL is fsynced every
	//	            SyncInterval, so an OS crash can lose the last window
	//	"none"      never fsync explicitly (WALBytesPerSync only)
	//
	// Any explicit value wins over WALSync, which is only consulted for "".
	SyncMode string

	// SyncInterval is the background WAL fsync period for SyncModeInterval.
	// Default 20ms.
	SyncInterval time.Duration

	// DedupFilterSize is the memory budget for the in-memory id filter that
	// lets plain saves skip their dedup point lookup. 0 selects
	// clamp(CacheSize/8, 4MiB, 256MiB); a negative value disables the filter
	// (every save then performs a point lookup, as it always did).
	DedupFilterSize int64
}

// SyncMode values for Options.SyncMode.
const (
	// SyncModeAuto derives durability from Options.WALSync.
	SyncModeAuto = ""
	// SyncModeCommit fsyncs every committed write group.
	SyncModeCommit = "commit"
	// SyncModeInterval commits without fsync and fsyncs the WAL every
	// Options.SyncInterval instead.
	SyncModeInterval = "interval"
	// SyncModeNone never fsyncs explicitly; only WALBytesPerSync applies.
	SyncModeNone = "none"
)

// DefaultOptions returns Options tuned for 2 cores and 2 GB RAM:
//
//	block cache   128 MiB
//	memtables     <= 64 MiB
//	compactions   1 concurrent
//	everything else is query working set + Go GC headroom
//
// Writes stay synchronous: SyncMode resolves to SyncModeCommit (an fsync per
// write group, so no acknowledged write is lost on an OS crash) and the
// shard count is probed from the volume's sync cost (see WriterShards).
func DefaultOptions(dir string) Options {
	return Options{
		Dir:                      dir,
		CacheSize:                128 << 20,
		MemTableSize:             32 << 20,
		WALSync:                  true,
		MaxLimit:                 1000,
		MaxConcurrentQueries:     16,
		MaxScanKeys:              500_000,
		WriteGroupMax:            512,
		WriteGroupInterval:       2 * time.Millisecond,
		MaxConcurrentCompactions: 1,
		SyncInterval:             20 * time.Millisecond,
	}
}

// HighPerfOptions returns Options tuned for 4+ cores and 8+ GB RAM: bigger
// caches, more concurrent queries and compactions, larger write groups.
// Suitable for public relays under sustained high write+read load.
//
// The write pipeline is laid out for throughput, trading the durability
// window that DefaultOptions keeps:
//
//	WriterShards     every core (min(32, GOMAXPROCS)): commits no longer
//	                 fsync individually, so groups no longer need to be
//	                 aggregated and parallel committers cost nothing.
//	SyncMode         interval: commits do not fsync, the WAL is fsynced
//	                 every SyncInterval instead. An OS crash can lose the
//	                 last window of acknowledged writes; that is the price
//	                 of the throughput. Measured on a 32-core box (200k
//	                 seeded events, 64 writers): 218k ev/s against 8.8k for
//	                 the synchronous profile on a volume whose syncs cost
//	                 5.2ms, and 226k against 274k on tmpfs, where syncs are
//	                 already free and the profile buys nothing.
//	DedupFilterSize  256 MiB, holding ~268M event ids at ~2% false positives
//	                 so plain saves skip their dedup point lookup.
//
// Use DefaultOptions (or SyncModeCommit) when acknowledged writes must
// survive a crash.
func HighPerfOptions(dir string) Options {
	return Options{
		Dir:                      dir,
		CacheSize:                2 << 30,
		MemTableSize:             128 << 20,
		WALSync:                  false, // SyncModeInterval supersedes it
		MaxLimit:                 5000,
		MaxConcurrentQueries:     64,
		MaxScanKeys:              2_000_000,
		WriteGroupMax:            2048,
		WriteGroupInterval:       2 * time.Millisecond,
		MaxConcurrentCompactions: 4,
		WriterShards:             min(32, runtime.GOMAXPROCS(0)),
		SyncMode:                 SyncModeInterval,
		SyncInterval:             20 * time.Millisecond,
		DedupFilterSize:          256 << 20,
	}
}

var (
	ErrClosed = errors.New("relaystore: store is closed")
	// ErrInvalidTimestamp is returned by SaveEvent/ReplaceEvent when the
	// event's CreatedAt is negative; the key encoding uses big-endian
	// uint64, so negative values would wrap and corrupt range scans.
	ErrInvalidTimestamp = errors.New("relaystore: negative CreatedAt is not allowed")
	// ErrScanBudgetExceeded is returned when a query stepped over more
	// index keys than Options.MaxScanKeys allows. It protects a small
	// node from pathological filters (e.g. COUNT over a huge time range).
	ErrScanBudgetExceeded = errors.New("relaystore: scan budget exceeded")
)

// Stats are cumulative counters since Open.
type Stats struct {
	EventsStored  int64
	EventsDup     int64
	EventsDeleted int64
	Queries       int64
	Counts        int64
	KeysScanned   int64
	EventsLoaded  int64

	// Histogram snapshots (counts per bucket). Bucket boundaries for
	// latency histograms: 1ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms,
	// 1s, +Inf. GroupSize buckets: 1, 2-4, 5-16, 17-64, 65-256,
	// 257-1024, 1025-4096, 4097-16384, 16385+.
	CommitHistSnapshot    [9]int64
	LoadBodyHistSnapshot  [9]int64
	QueryHistSnapshot     [9]int64
	GroupSizeHistSnapshot [9]int64
}

// hist is an internal concurrency-safe histogram with 9 buckets.
type hist struct {
	b [9]atomic.Int64
}

func (h *hist) record(us int64) {
	switch {
	case us < 1000:
		h.b[0].Add(1)
	case us < 5000:
		h.b[1].Add(1)
	case us < 10000:
		h.b[2].Add(1)
	case us < 25000:
		h.b[3].Add(1)
	case us < 50000:
		h.b[4].Add(1)
	case us < 100000:
		h.b[5].Add(1)
	case us < 250000:
		h.b[6].Add(1)
	case us < 1000000:
		h.b[7].Add(1)
	default:
		h.b[8].Add(1)
	}
}

func (h *hist) recordGroupSz(sz int64) {
	switch {
	case sz < 2:
		h.b[0].Add(1)
	case sz < 5:
		h.b[1].Add(1)
	case sz < 17:
		h.b[2].Add(1)
	case sz < 65:
		h.b[3].Add(1)
	case sz < 257:
		h.b[4].Add(1)
	case sz < 1025:
		h.b[5].Add(1)
	case sz < 4097:
		h.b[6].Add(1)
	case sz < 16385:
		h.b[7].Add(1)
	default:
		h.b[8].Add(1)
	}
}

func (h *hist) snapshot() [9]int64 {
	var s [9]int64
	for i := range h.b {
		s[i] = h.b[i].Load()
	}
	return s
}

// writeReq is one mutation: a save (del=false, replace=false, ev+raw set),
// a delete (del=true, ev is the fully-loaded event being removed), or a
// replace (replace=true, ev is the new event; existing versions are
// discovered by the writer goroutine itself). Routing replaces through the
// same write pipeline guarantees same-key replaces are serialized FIFO by
// the single writer.
type writeReq struct {
	ev      *nostr.Event
	raw     []byte
	bloom   []byte // content bloom signature ('F' value); nil when content <3B
	del     bool
	replace bool
	res     chan writeRes
}

type writeRes struct {
	stored  bool
	deleted []nostr.Event // replace=true: what was actually deleted
	err     error
}

// PebbleStore is a persistent Nostr event database backed by Pebble
// (LSM tree). It implements the Store interface and is safe for
// concurrent use.
type PebbleStore struct {
	opts Options
	db   *pebble.DB
	cch  *pebble.Cache

	// write pipeline: one group-commit shard per disjoint slice of the
	// mutation key space (see writer.go)
	shards   []*writeShard
	syncMode string
	syncStop chan struct{}
	idFilter *idFilter
	// commitCost is an EWMA (microseconds) of how long one group commit
	// takes; the shards use it to size their batching window (see groupWait).
	commitCost atomic.Int64
	wg         sync.WaitGroup
	closed     atomic.Bool

	qsem chan struct{} // query concurrency gate

	// sendMu serializes Close against in-flight sends on the shard channels.
	// Writers hold RLock while sending; Close holds Lock before closing the
	// channels, so no send can race a close (which would panic). Writers that
	// passed the closed check before Close runs either already delivered
	// their send or block until the channel is closed and the shard drains
	// its group; the reply channel stays open, so they never deadlock.
	sendMu sync.RWMutex

	commitHist    hist
	loadBodyHist  hist
	queryHist     hist
	groupSizeHist hist

	stats struct {
		stored  atomic.Int64
		dup     atomic.Int64
		deleted atomic.Int64
		queries atomic.Int64
		counts  atomic.Int64
		scanned atomic.Int64
		loaded  atomic.Int64
	}
}

// Discard logger and tracers.
type NoopLoggerAndTracer struct{}

var _ pebble.LoggerAndTracer = NoopLoggerAndTracer{}

func (l NoopLoggerAndTracer) Infof(format string, args ...interface{}) {}

func (l NoopLoggerAndTracer) Errorf(format string, args ...interface{}) {}

func (l NoopLoggerAndTracer) Fatalf(format string, args ...interface{}) {}

func (l NoopLoggerAndTracer) Eventf(ctx context.Context, format string, args ...interface{}) {
}

func (l NoopLoggerAndTracer) IsTracingEnabled(ctx context.Context) bool {
	return false
}

// Open opens (or creates) a store and starts the write pipeline.
func Open(opts Options) (*PebbleStore, error) {
	if opts.Dir == "" {
		return nil, errors.New("relaystore: Options.Dir is required")
	}
	d := DefaultOptions(opts.Dir)
	// fill unset fields with defaults
	if opts.CacheSize == 0 {
		opts.CacheSize = d.CacheSize
	}
	if opts.MemTableSize == 0 {
		opts.MemTableSize = d.MemTableSize
	}
	if opts.MaxLimit == 0 {
		opts.MaxLimit = d.MaxLimit
	}
	if opts.MaxConcurrentQueries == 0 {
		opts.MaxConcurrentQueries = d.MaxConcurrentQueries
	}
	if opts.MaxScanKeys == 0 {
		opts.MaxScanKeys = d.MaxScanKeys
	}
	if opts.WriteGroupMax == 0 {
		opts.WriteGroupMax = d.WriteGroupMax
	}
	if opts.WriteGroupInterval == 0 {
		opts.WriteGroupInterval = d.WriteGroupInterval
	}
	if opts.MaxConcurrentCompactions == 0 {
		opts.MaxConcurrentCompactions = d.MaxConcurrentCompactions
	}
	switch opts.SyncMode {
	case SyncModeCommit, SyncModeInterval, SyncModeNone:
	case SyncModeAuto:
		if opts.WALSync {
			opts.SyncMode = SyncModeCommit
		} else {
			opts.SyncMode = SyncModeNone
		}
	default:
		return nil, fmt.Errorf("relaystore: unknown SyncMode %q", opts.SyncMode)
	}
	if opts.WriterShards == 0 {
		opts.WriterShards = defaultWriterShards(opts.Dir, opts.SyncMode)
	}
	if opts.WriterShards < 1 {
		opts.WriterShards = 1
	}
	if opts.SyncInterval <= 0 {
		opts.SyncInterval = d.SyncInterval
	}

	cch := pebble.NewCache(opts.CacheSize)
	maxComp := opts.MaxConcurrentCompactions
	popts := &pebble.Options{
		Cache:                       cch,
		MemTableSize:                opts.MemTableSize,
		MemTableStopWritesThreshold: 2,
		MaxOpenFiles:                512,
		WALBytesPerSync:             1 << 20,
		Merger:                      CounterMerger,
		// pebble/v2 caps background compaction concurrency through a
		// [lower, upper] range instead of the old MaxConcurrentCompactions
		CompactionConcurrencyRange: func() (int, int) { return 1, maxComp },
		// discard logging and tracing
		Logger:          NoopLoggerAndTracer{},
		LoggerAndTracer: NoopLoggerAndTracer{},
	}
	// Pebble defaults ship without bloom filters and with 2MB target files,
	// which is fine for tiny KV workloads but brutal here: every point get
	// (event body load, write dedup check) would probe several levels, and a
	// multi-GB store would shatter into hundreds of small SSTs, making every
	// iterator expensive to create. Bloom filters short-circuit point gets;
	// in v2, TargetFileSizes[0] sets L0's file size and each later level
	// defaults to doubling it, so 16MB here keeps every level's files large.
	popts.TargetFileSizes[0] = 16 << 20
	for i := range popts.Levels {
		popts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}
	db, err := pebble.Open(opts.Dir, popts)
	if err != nil {
		cch.Unref()
		return nil, fmt.Errorf("relaystore: open pebble: %w", err)
	}

	s := &PebbleStore{
		opts:     opts,
		db:       db,
		cch:      cch,
		qsem:     make(chan struct{}, opts.MaxConcurrentQueries),
		syncMode: opts.SyncMode,
	}
	if opts.DedupFilterSize >= 0 {
		size := opts.DedupFilterSize
		if size == 0 {
			size = min(max(opts.CacheSize/8, 4<<20), 256<<20)
		}
		f := newIDFilter(size)
		if _, err := s.buildIDFilter(f); err != nil {
			_ = db.Close()
			cch.Unref()
			return nil, fmt.Errorf("relaystore: build id filter: %w", err)
		}
		s.idFilter = f
	}
	s.shards = make([]*writeShard, opts.WriterShards)
	for i := range s.shards {
		s.shards[i] = newWriteShard(s, uint32(i))
	}
	for _, sh := range s.shards {
		s.wg.Add(1)
		go sh.run()
	}
	if opts.SyncMode == SyncModeInterval {
		s.syncStop = make(chan struct{})
		s.wg.Add(1)
		go s.syncLoop()
	}
	return s, nil
}

// buildIDFilter seeds the dedup filter from the locator index. The filter
// must contain every stored id: a filter that reported a stored id as absent
// would let a duplicate save through and double count its rollup counters.
func (s *PebbleStore) buildIDFilter(f *idFilter) (int64, error) {
	it, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{pfxLocator},
		UpperBound: []byte{pfxLocator + 1},
	})
	if err != nil {
		return 0, err
	}
	defer it.Close()
	var n int64
	for it.First(); it.Valid(); it.Next() {
		k := it.Key()
		if len(k) != 1+idLen {
			continue
		}
		var id nostr.ID
		copy(id[:], k[1:])
		f.add(id)
		n++
	}
	return n, it.Error()
}

// syncLoop is the SyncModeInterval durability pump: commits run without
// fsync and the WAL is synced on this schedule instead.
func (s *PebbleStore) syncLoop() {
	defer s.wg.Done()
	t := time.NewTicker(s.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			_ = s.db.LogData(nil, pebble.Sync)
		case <-s.syncStop:
			return
		}
	}
}

// OpenDir opens a store at dir with the default 2C2G-tuned options.
func OpenDir(dir string) (*PebbleStore, error) { return Open(DefaultOptions(dir)) }

// fsyncProbeThreshold separates "a sync is cheap" from "a sync is
// expensive". Reference points measured with probeSyncCost: tmpfs ~0µs, a
// dev box's btrfs 5.2ms, a server NVMe with ext4/xfs around 0.1-0.5ms.
const fsyncProbeThreshold = 500 * time.Microsecond

// defaultWriterShards picks the shard count when Options.WriterShards is 0.
// Only durable commits pay a sync per group, so only they need the probe: a
// sync is amortized over one group, which makes a single large-group
// committer win when syncs are expensive and every core win when they are
// cheap.
func defaultWriterShards(dir, syncMode string) int {
	if syncMode != SyncModeCommit {
		return min(32, runtime.GOMAXPROCS(0))
	}
	if cost, ok := probeSyncCost(dir); ok && cost >= fsyncProbeThreshold {
		return 1
	}
	return min(32, runtime.GOMAXPROCS(0))
}

// probeSyncCost estimates the cost of one WAL sync on the volume holding
// dir by syncing a small scratch file a few times. It reports false when the
// probe cannot run, in which case the caller keeps the cheap-sync default.
func probeSyncCost(dir string) (time.Duration, bool) {
	// The store directory may not exist yet on first open; Pebble would
	// create it anyway.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, false
	}
	f, err := os.CreateTemp(dir, "pebbledb2-sync-probe-")
	if err != nil {
		return 0, false
	}
	name := f.Name()
	defer func() {
		_ = f.Close()
		_ = os.Remove(name)
	}()

	buf := make([]byte, 4096)
	const rounds = 3
	var total time.Duration
	for i := 0; i < rounds; i++ {
		if _, err := f.Write(buf); err != nil {
			return 0, false
		}
		t0 := time.Now()
		if err := f.Sync(); err != nil {
			return 0, false
		}
		total += time.Since(t0)
	}
	return total / rounds, true
}

// Close drains the write pipeline and closes the database.
func (s *PebbleStore) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	s.sendMu.Lock()
	for _, sh := range s.shards {
		close(sh.ch)
	}
	s.sendMu.Unlock()
	if s.syncStop != nil {
		close(s.syncStop)
	}
	s.wg.Wait()
	err := s.db.Close()
	s.cch.Unref()
	return err
}

// Stats returns cumulative counters.
func (s *PebbleStore) Stats() Stats {
	return Stats{
		EventsStored:  s.stats.stored.Load(),
		EventsDup:     s.stats.dup.Load(),
		EventsDeleted: s.stats.deleted.Load(),
		Queries:       s.stats.queries.Load(),
		Counts:        s.stats.counts.Load(),
		KeysScanned:   s.stats.scanned.Load(),
		EventsLoaded:  s.stats.loaded.Load(),

		CommitHistSnapshot:    s.commitHist.snapshot(),
		LoadBodyHistSnapshot:  s.loadBodyHist.snapshot(),
		QueryHistSnapshot:     s.queryHist.snapshot(),
		GroupSizeHistSnapshot: s.groupSizeHist.snapshot(),
	}
}

// Options returns the effective options, with every default resolved.
func (s *PebbleStore) Options() Options { return s.opts }

// Metrics exposes the underlying Pebble metrics (LSM shape, cache hit
// rate, compaction debt) for monitoring.
func (s *PebbleStore) Metrics() *pebble.Metrics { return s.db.Metrics() }

// Compact forces a full compaction of the LSM down to the bottom level.
// Call it after a bulk import: it collapses the fragmented LSM (and drops
// shadowed index entries) so queries see few, large SSTs instead of
// hundreds of small ones.
func (s *PebbleStore) Compact() error {
	return s.db.Compact(context.Background(), []byte{0x00}, []byte{0xFF}, true)
}

// computeBloomMinTS finds the created_at of the oldest content-signature key,
// or MaxInt64 when no signatures exist yet (e.g. a database created before
// the feature). Two iterator seeks make this cheap even on huge databases.
func (s *PebbleStore) indexedTag(name string) bool {
	if s.opts.IndexedTags == nil {
		return len(name) == 1
	}
	return s.opts.IndexedTags[name]
}

func (s *PebbleStore) Init(ctx context.Context) error {
	return nil
}

// SaveEvent persists an event and all its index entries.
// Saving an already-known id is an idempotent no-op (nil error).
func (s *PebbleStore) SaveEvent(ctx context.Context, ev nostr.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.save(&ev)
	return err
}

// save is the write-pipeline entry point; stored=false means the id
// already existed (dedup by id).
func (s *PebbleStore) save(ev *nostr.Event) (bool, error) {
	if ev.CreatedAt < 0 {
		return false, ErrInvalidTimestamp
	}
	bin := make([]byte, betterbinary.Measure(*ev))
	if err := betterbinary.Marshal(*ev, bin); err != nil {
		return false, err
	}
	req := &writeReq{ev: ev, raw: bin, bloom: contentBloom(ev.Content), res: make(chan writeRes, 1)}
	r := s.submit(req)
	return r.stored, r.err
}

// submit routes a mutation to the shard owning its read-modify-write domain
// and waits for the committed result.
func (s *PebbleStore) submit(req *writeReq) writeRes {
	var sh *writeShard
	if req.replace {
		sh = s.shardForReplace(req.ev)
	} else {
		sh = s.shardForID(req.ev.ID)
	}
	s.sendMu.RLock()
	defer s.sendMu.RUnlock()
	if s.closed.Load() {
		return writeRes{err: ErrClosed}
	}
	select {
	case sh.ch <- req:
	default:
		// backpressure: block instead of dropping
		sh.ch <- req
	}
	return <-req.res
}

// readCounter returns the current value of a rollup counter (0 if absent).
func (s *PebbleStore) readCounter(key []byte) (int64, error) {
	vb, cl, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	return dec64(vb), nil
}

// getEvent fetches one event by id (locator hop + body read); internal,
// used by the delete pipeline to derive the index keys being removed.
// Returns (nil, nil) when the id is unknown.
func (s *PebbleStore) getEvent(id nostr.ID) (*nostr.Event, error) {
	tsb, cl, err := s.db.Get(locatorKey(id[:]))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	ts := binary.BigEndian.Uint64(tsb)
	cl.Close()
	return s.loadBody(ts, id)
}

// DeleteEvent removes an event and all its index entries; deleting an
// unknown id is a no-op. NIP-09 authorization ("only the author may
// delete") is the relay layer's job: load via QueryEvents, compare
// pubkeys, then call DeleteEvent.
func (s *PebbleStore) DeleteEvent(ctx context.Context, id nostr.ID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.delete(id)
	return err
}

// delete is the delete pipeline entry.
func (s *PebbleStore) delete(id nostr.ID) (deleted bool, err error) {
	ev, err := s.getEvent(id)
	if err != nil || ev == nil {
		return false, err
	}
	req := &writeReq{ev: ev, del: true, res: make(chan writeRes, 1)}
	r := s.submit(req)
	return r.stored, r.err
}

func (s *PebbleStore) acquire(ctx context.Context) error {
	select {
	case s.qsem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *PebbleStore) release() { <-s.qsem }

// ReplaceEvent implements NIP-01 replaceable/addressable semantics:
//
//   - non-replaceable kinds: plain save, deleted == nil
//   - replaceable (0, 3, 10000-19999): keeps the newest per (pubkey, kind)
//   - addressable (30000-39999): keeps the newest per (pubkey, kind, d-tag)
//
// If a newer (or equal) version already exists, the incoming event is NOT
// stored and deleted is empty. Otherwise the incoming event is stored and
// every superseded version is physically deleted and returned.
//
// The whole check-and-swap runs inside the single writer goroutine, so
// concurrent ReplaceEvent calls for the same (pubkey, kind[, d]) are
// strictly serialized FIFO — last writer wins is guaranteed.
func (s *PebbleStore) ReplaceEvent(ctx context.Context, ev nostr.Event) ([]nostr.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ev.Kind.IsReplaceable() && !ev.Kind.IsAddressable() {
		return nil, s.SaveEvent(ctx, ev)
	}
	return s.replace(&ev)
}

// replace routes the whole replace operation through the write pipeline so
// the shard owning this (pubkey,kind,dHash) domain is the only decision
// point.
func (s *PebbleStore) replace(ev *nostr.Event) ([]nostr.Event, error) {
	if ev.CreatedAt < 0 {
		return nil, ErrInvalidTimestamp
	}
	bin := make([]byte, betterbinary.Measure(*ev))
	if err := betterbinary.Marshal(*ev, bin); err != nil {
		return nil, err
	}
	req := &writeReq{ev: ev, raw: bin, bloom: contentBloom(ev.Content), replace: true, res: make(chan writeRes, 1)}
	r := s.submit(req)
	return r.deleted, r.err
}

// findReplaceVersions queries the DB for all existing versions of the same
// (pubkey, kind[, d]) tuple as ev. Called only from the writer goroutine;
// the single-writer serialization means no concurrent replace can mutate
// the result between query and write.
func (s *PebbleStore) findReplaceVersions(ev *nostr.Event) (existing []*nostr.Event, newest *nostr.Event, err error) {
	f := nostr.Filter{
		Authors: []nostr.PubKey{ev.PubKey},
		Kinds:   []nostr.Kind{ev.Kind},
	}
	if ev.Kind.IsAddressable() {
		f.Tags = nostr.TagMap{"d": {ev.Tags.GetD()}}
	}
	// use a fresh context: we are inside the writer goroutine and the
	// caller's ctx may already be cancelled; we still must finish the
	// replace to keep counters consistent.
	// -1 disables the limit clamp: replace semantics must consider every
	// existing version, even when there are more than Options.MaxLimit.
	c, err := s.newFilterRun(&f, true, -1).openCursor(context.Background())
	if err != nil {
		return nil, nil, err
	}
	for c.valid {
		existing = append(existing, c.cur.ev)
		c.advance()
	}
	if err := c.finish(); err != nil {
		return nil, nil, err
	}
	for _, e := range existing {
		if newest == nil || e.CreatedAt > newest.CreatedAt {
			newest = e
		}
	}
	return existing, newest, nil
}
