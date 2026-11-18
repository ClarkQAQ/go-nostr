package pebbledb

import (
	"encoding/binary"
	"time"

	"fiatjaf.com/nostr"
	"github.com/cockroachdb/pebble/v2"
)

// The write pipeline is split into independent shards, each a group-commit
// loop over its own Pebble batch. A mutation that must be ordered against
// another mutation has to land in the same shard; only three operations
// carry that requirement:
//
//   - a plain save is a read-modify-write against its own id (a dedup race
//     would double count the rollup counters),
//   - a delete is a read-modify-write against its own id,
//   - a replace is a read-modify-write against (pubkey, kind, dHash).
//
// Every other part of an event write is order independent: locator, body,
// bloom and index entries are deterministic Set operations, and rollup
// counters and HLL sketches are Pebble merge operands whose merger is
// commutative. Concurrent commits from different shards are therefore safe,
// and Pebble's commit pipeline coalesces their WAL syncs into one fsync.
type writeShard struct {
	s   *PebbleStore
	idx uint32
	ch  chan *writeReq

	// per-shard state, reused across groups
	group        []*writeReq
	pend         []pendingWrite
	seenSave     map[nostr.ID]struct{}
	seenDel      map[nostr.ID]struct{}
	replaces     map[replaceKey]*replaceState
	counterDelta map[string]int64
}

type pendingWrite struct {
	req     *writeReq
	deleted []nostr.Event // replace only: versions actually deleted
}

// replaceKey identifies the read-modify-write domain of a replaceable or
// addressable event.
type replaceKey struct {
	pk    nostr.PubKey
	kind  uint32
	dHash string // empty for replaceable; d-tag value for addressable
}

type replaceState struct {
	newest   *nostr.Event   // running newest in DB+group
	toDelete []*nostr.Event // events to delete at commit
}

func newWriteShard(s *PebbleStore, idx uint32) *writeShard {
	return &writeShard{
		s:            s,
		idx:          idx,
		ch:           make(chan *writeReq, s.opts.WriteGroupMax*2),
		group:        make([]*writeReq, 0, s.opts.WriteGroupMax),
		seenSave:     make(map[nostr.ID]struct{}, s.opts.WriteGroupMax),
		seenDel:      make(map[nostr.ID]struct{}, 8),
		replaces:     make(map[replaceKey]*replaceState, 4),
		counterDelta: make(map[string]int64, s.opts.WriteGroupMax),
	}
}

// shardForID routes plain saves and deletes. Event ids are SHA-256 digests,
// so their leading bytes are already uniform.
func (s *PebbleStore) shardForID(id nostr.ID) *writeShard {
	return s.shards[binary.LittleEndian.Uint32(id[:4])%uint32(len(s.shards))]
}

// shardForReplace routes replaceable and addressable events by their
// read-modify-write domain so that same-tuple replaces stay serialized FIFO.
func (s *PebbleStore) shardForReplace(ev *nostr.Event) *writeShard {
	h := fnv1a64(fnvOffset64, ev.PubKey[:])
	var kind [4]byte
	binary.BigEndian.PutUint32(kind[:], uint32(ev.Kind))
	h = fnv1a64(h, kind[:])
	if ev.Kind.IsAddressable() {
		h = fnv1a64String(h, ev.Tags.GetD())
	}
	return s.shards[h%uint64(len(s.shards))]
}

// fnv1a64String is fnv1a64 over a string without the []byte conversion.
func fnv1a64String(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= fnvPrime64
	}
	return h
}

// writeOptions returns the commit durability for this store's sync mode.
func (s *PebbleStore) writeOptions() *pebble.WriteOptions {
	if s.syncMode == SyncModeCommit {
		return pebble.Sync
	}
	return pebble.NoSync
}

// groupWait is how long a shard with a backlog waits for more producers.
//
// Waiting trades latency for commit amortization: a group is what one commit
// (and one fsync, in SyncModeCommit) is spread over, so waiting pays off
// exactly when commits are expensive. On a volume with 5.25ms fsyncs the
// historical 2ms window measured 35.5k ev/s against 20.0k for committing a
// partial group immediately; on tmpfs, where a commit costs microseconds,
// the same window capped throughput at 22.1k ev/s against 124.0k for
// committing immediately. The observed commit cost therefore sets the
// window, capped by WriteGroupInterval.
func (s *PebbleStore) groupWait() time.Duration {
	wait := time.Duration(s.commitCost.Load()) * time.Microsecond
	if wait > s.opts.WriteGroupInterval {
		wait = s.opts.WriteGroupInterval
	}
	if wait < 0 {
		wait = 0
	}
	return wait
}

// storedAlready reports whether the id is already in the database. When the
// id filter is enabled and reports the id as absent the point lookup is
// skipped: filter bits are only ever set, so an absent id was never written.
func (sh *writeShard) storedAlready(id nostr.ID) bool {
	if f := sh.s.idFilter; f != nil && !f.maybeContains(id) {
		return false
	}
	_, closer, err := sh.s.db.Get(locatorKey(id[:]))
	if closer != nil {
		closer.Close()
	}
	return err == nil
}

// run is the shard's group-commit loop: it coalesces pending mutations into
// one Pebble batch per group, so N events cost ~1 WAL fsync.
func (sh *writeShard) run() {
	defer sh.s.wg.Done()
	limit := sh.s.opts.WriteGroupMax
	group := sh.group
	for {
		first, ok := <-sh.ch
		if !ok {
			return // closed
		}
		group = append(group[:0], first)

		// drain any backlog without waiting
	backlog:
		for len(group) < limit {
			select {
			case r, ok := <-sh.ch:
				if !ok {
					sh.commitGroup(group)
					return
				}
				group = append(group, r)
			default:
				break backlog
			}
		}

		if len(group) <= 1 {
			// single write, no backlog — commit immediately
			sh.commitGroup(group)
			continue
		}
		wait := sh.s.groupWait()
		if wait <= 0 {
			// commits are cheap here: waiting would only add latency, and it
			// would cap throughput at pending-producers/wait
			sh.commitGroup(group)
			continue
		}

		// backlog exists: wait for more producers to arrive so the commit is
		// amortized over a bigger group
		timer := time.NewTimer(wait)
	collect:
		for len(group) < limit {
			select {
			case r, ok := <-sh.ch:
				if !ok {
					timer.Stop()
					sh.commitGroup(group)
					return
				}
				group = append(group, r)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		sh.commitGroup(group)
	}
}

func (sh *writeShard) commitGroup(group []*writeReq) {
	s := sh.s
	t0 := time.Now()
	defer func() {
		cost := time.Since(t0).Microseconds()
		// ewma of the commit cost, sampled by every shard
		s.commitCost.Store((s.commitCost.Load()*3 + cost) / 4)
		s.groupSizeHist.recordGroupSz(int64(len(group)))
		s.commitHist.record(cost)
	}()
	batch := s.db.NewBatch()
	defer batch.Close()

	pend := sh.pend[:0]
	seenSave := sh.seenSave
	seenDel := sh.seenDel
	replaces := sh.replaces
	counterDelta := sh.counterDelta
	clear(seenSave)
	clear(seenDel)
	clear(replaces)
	clear(counterDelta)
	defer func() {
		sh.group = group[:0]
		sh.pend = pend[:0]
	}()

	addDelta := func(key []byte, d int64) { counterDelta[string(key)] += d }
	bump := func(ev *nostr.Event, d int64) {
		day := dayOf(int64(ev.CreatedAt))
		hour := hourOf(int64(ev.CreatedAt))
		kind := uint32(ev.Kind)
		addDelta(counterKey(kindDayCounterPrefix(kind), day), d)
		addDelta(counterKey(dayCounterPrefix(), day), d)
		addDelta(counterKey(kindHourCounterPrefix(kind), hour), d)
		addDelta(counterKey(hourCounterPrefix(), hour), d)
		addDelta(pkKindCounterKey(ev.PubKey[:], kind), d)
	}
	mkReplaceKey := func(ev *nostr.Event) replaceKey {
		k := replaceKey{pk: ev.PubKey, kind: uint32(ev.Kind)}
		if ev.Kind.IsAddressable() {
			k.dHash = ev.Tags.GetD()
		}
		return k
	}

	for _, req := range group {
		id := req.ev.ID
		lk := locatorKey(id[:])
		ts := uint64(req.ev.CreatedAt)

		if req.replace {
			// The shard is the only decision point for this
			// (pubkey,kind,dHash) domain, so same-key replaces are strictly
			// serialized FIFO. We maintain a per-group ledger so that
			// replace #2 sees the (uncommitted) effect of replace #1 in the
			// same group.
			rkey := mkReplaceKey(req.ev)
			st, ok := replaces[rkey]
			if !ok {
				// First replace for this key in the group: load DB state.
				existing, newest, err := s.findReplaceVersions(req.ev)
				if err != nil {
					req.res <- writeRes{err: err}
					continue
				}
				st = &replaceState{newest: newest}
				for _, e := range existing {
					st.toDelete = append(st.toDelete, e)
				}
				replaces[rkey] = st
			}

			// Decide: is req.ev strictly newer than the running newest?
			if st.newest != nil && st.newest.CreatedAt >= req.ev.CreatedAt {
				req.res <- writeRes{stored: false}
				continue
			}

			// Accept: req.ev becomes the running newest. Whatever was the
			// previous newest (DB-sourced or in-group) is now superseded by
			// req.ev. Attribute ALL pending deletions to req.ev: from the
			// caller's perspective, req.ev is the one that won and caused
			// every prior version to be removed.
			deleted := make([]nostr.Event, 0, len(st.toDelete)+1)
			for _, old := range st.toDelete {
				if old.ID == id {
					continue
				}
				if _, dup := seenDel[old.ID]; !dup {
					seenDel[old.ID] = struct{}{}
					deleted = append(deleted, *old)
				}
			}
			if st.newest != nil && st.newest.ID != id {
				if _, dup := seenDel[st.newest.ID]; !dup {
					seenDel[st.newest.ID] = struct{}{}
					deleted = append(deleted, *st.newest)
				}
			}
			// Reset ledger: the running newest is now req.ev; nothing else
			// pending deletion for this key yet.
			st.newest = req.ev
			st.toDelete = st.toDelete[:0]

			// Dedup: same id saved twice in one group is a no-op.
			if _, dup := seenSave[id]; dup {
				s.stats.dup.Add(1)
				req.res <- writeRes{stored: false}
				continue
			}
			seenSave[id] = struct{}{}

			// Id-exists-in-DB check is unnecessary: even if the id is in DB,
			// we just re-Set (Pebble dedups by key; value is the same encTS).
			// Saves one point lookup per replace.
			if err := batch.Set(lk, encTS(ts), nil); err != nil {
				req.res <- writeRes{err: err}
				continue
			}
			if err := batch.Set(bodyKey(ts, id[:]), req.raw, nil); err != nil {
				req.res <- writeRes{err: err}
				continue
			}
			for _, k := range indexKeysFor(req.ev, s.indexedTag) {
				_ = batch.Set(k, nil, nil)
			}
			if req.bloom != nil {
				_ = batch.Set(bloomKey(ts, id[:]), req.bloom, nil)
			}
			addHLLMerges(batch, req.ev)
			bump(req.ev, 1)
			// Apply deletions for the versions we just superseded. We delete
			// their locator, body, and index keys, and decrement counters.
			for i := range deleted {
				old := &deleted[i]
				oldLk := locatorKey(old.ID[:])
				oldTs := uint64(old.CreatedAt)
				_ = batch.Delete(oldLk, nil)
				_ = batch.Delete(bodyKey(oldTs, old.ID[:]), nil)
				_ = batch.Delete(bloomKey(oldTs, old.ID[:]), nil)
				for _, k := range indexKeysFor(old, s.indexedTag) {
					_ = batch.Delete(k, nil)
				}
				bump(old, -1)
			}
			pend = append(pend, pendingWrite{req: req, deleted: deleted})
			continue
		}

		if !req.del {
			if _, dup := seenSave[id]; dup {
				s.stats.dup.Add(1)
				req.res <- writeRes{stored: false}
				continue
			}
			seenSave[id] = struct{}{}

			if sh.storedAlready(id) {
				s.stats.dup.Add(1)
				req.res <- writeRes{stored: false}
				continue
			}

			if err := batch.Set(lk, encTS(ts), nil); err != nil {
				req.res <- writeRes{err: err}
				continue
			}
			if err := batch.Set(bodyKey(ts, id[:]), req.raw, nil); err != nil {
				req.res <- writeRes{err: err}
				continue
			}
			for _, k := range indexKeysFor(req.ev, s.indexedTag) {
				_ = batch.Set(k, nil, nil)
			}
			if req.bloom != nil {
				_ = batch.Set(bloomKey(ts, id[:]), req.bloom, nil)
			}
			addHLLMerges(batch, req.ev)
			bump(req.ev, 1)
			// Remember the id as soon as it enters the batch: the filter is
			// a superset of the database, so a later hit only costs a Get.
			if f := s.idFilter; f != nil {
				f.add(id)
			}
			pend = append(pend, pendingWrite{req: req})
		} else {
			// delete: skip if already deleted (in this group or before)
			if _, dup := seenDel[id]; dup {
				req.res <- writeRes{stored: false}
				continue
			}
			seenDel[id] = struct{}{}
			if !sh.storedAlready(id) {
				req.res <- writeRes{stored: false}
				continue
			}

			_ = batch.Delete(lk, nil)
			_ = batch.Delete(bodyKey(ts, id[:]), nil)
			_ = batch.Delete(bloomKey(ts, id[:]), nil)
			for _, k := range indexKeysFor(req.ev, s.indexedTag) {
				_ = batch.Delete(k, nil)
			}
			bump(req.ev, -1)
			pend = append(pend, pendingWrite{req: req})
		}
	}

	// apply rollup counter deltas as pebble.Merge operands: the DB-owned
	// Merger sums them with any prior value at read/compaction time, so we
	// skip the per-key read-modify-write entirely.
	for ckey, delta := range counterDelta {
		if delta == 0 {
			continue
		}
		if err := batch.Merge([]byte(ckey), enc64(delta), nil); err != nil {
			for _, p := range pend {
				p.req.res <- writeRes{err: err}
			}
			return
		}
	}

	err := batch.Commit(s.writeOptions())
	for _, p := range pend {
		if err == nil {
			if p.req.replace {
				s.stats.stored.Add(1)
				s.stats.deleted.Add(int64(len(p.deleted)))
			} else if p.req.del {
				s.stats.deleted.Add(1)
			} else {
				s.stats.stored.Add(1)
			}
		}
		p.req.res <- writeRes{stored: err == nil, deleted: p.deleted, err: err}
	}
}
