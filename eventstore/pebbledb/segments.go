package pebbledb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"slices"

	"github.com/cockroachdb/pebble/v2"
)

// G indexes (term prefix, latest time, segment). A stores page prefixes for
// retirement and h holds pages of time-ordered document references. All
// pieces, the delta deletes and segment retirement publish in one batch.
type segmentDoc struct {
	ref     searchRef
	content []byte
}
type segmentMeta struct {
	id, month, size, maxTS uint64
	docs                   int
}

func segmentGet(r pebble.Reader, k []byte) ([]byte, error) {
	v, c, err := r.Get(k)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := bytes.Clone(v)
	return out, c.Close()
}
func segPrefixIter(ctx context.Context, r pebble.Reader, p []byte) (*pebble.Iterator, error) {
	return r.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: p, UpperBound: prefixSuccessor(p)})
}
func (s *PebbleStore) segmentCaps() (int, uint64) {
	return min(s.opts.SegmentDocs, maxSegmentDocs), uint64(min(s.opts.SegmentBytes, maxSegmentBytes))
}
func waitingKey(m segmentMeta) []byte {
	return append(segKey('I', m.month), byte(bits.Len(uint(m.docs-1))), byte(bits.Len64(m.size-1)))
}
func (s *PebbleStore) canPair(m segmentMeta) bool {
	n, b := s.segmentCaps()
	return uint64(2)<<bits.Len(uint(m.docs-1)) <= uint64(n) && uint64(2)<<bits.Len64(m.size-1) <= b
}
func getSegmentMeta(r pebble.Reader, id uint64) (segmentMeta, error) {
	b, err := segmentGet(r, segKey('s', id))
	if err != nil {
		return segmentMeta{}, err
	}
	if len(b) != 28 {
		return segmentMeta{}, errSegment
	}
	m := segmentMeta{id, binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[8:]), binary.BigEndian.Uint64(b[20:]), int(binary.BigEndian.Uint32(b[16:]))}
	if m.docs < 1 || m.docs > maxSegmentDocs {
		return segmentMeta{}, errSegment
	}
	return m, nil
}
func segmentPage(id uint64, block int) []byte {
	return binary.BigEndian.AppendUint32(segKey('h', id), uint32(block))
}
func nextSegmentID(r pebble.Reader) (uint64, error) {
	b, err := segmentGet(r, []byte{'S'})
	if err != nil {
		return 0, err
	}
	if b == nil {
		return 1, nil
	}
	if len(b) != 8 || binary.BigEndian.Uint64(b) == ^uint64(0) {
		return 0, errSegment
	}
	return binary.BigEndian.Uint64(b) + 1, nil
}

func (s *PebbleStore) buildSegment(ctx context.Context) (bool, error) {
	return s.buildReadySegment(ctx, true)
}

// The month ledger provides a lower bound even when newer writes arrive out of
// timestamp order. The snapshot only walks the selected UTC month.
func (s *PebbleStore) buildReadySegment(ctx context.Context, allowTail bool) (bool, error) {
	ts, ok := s.pickPendingMonth(allowTail)
	if !ok {
		return false, nil
	}
	snap := s.db.NewSnapshot()
	defer snap.Close()
	limit, byteLimit := s.segmentCaps()
	m := segmentMeta{month: searchMonth(ts)}
	it, err := snap.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: segKey('D', ts), UpperBound: segKey('D', nextSearchMonth(ts))})
	if err != nil {
		return false, err
	}
	defer it.Close()
	var docs []segmentDoc
	for ok := it.First(); ok; ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		k := it.Key()
		if len(k) != 1+refSize {
			return false, errSegment
		}
		raw, err := it.ValueAndErr()
		if err != nil {
			return false, err
		}
		size, err := deltaContentSize(raw)
		if err != nil {
			return false, err
		}
		if raw[0]&2 != 0 {
			continue
		}
		if len(docs) > 0 && m.size+uint64(size) > byteLimit {
			break
		}
		docs = append(docs, segmentDoc{readRef(k[1:]), bytes.Clone(raw)})
		m.size += uint64(size)
		if len(docs) == limit || m.size >= byteLimit {
			break
		}
	}
	if err := it.Error(); err != nil {
		return false, err
	}
	if len(docs) == 0 {
		return false, nil
	}
	slices.Reverse(docs)
	if err := s.publishSegment(ctx, snap, m, docs, nil, nil, nil); err != nil {
		return false, err
	}
	return true, nil
}

// The caller owns the maintenance token. An oversized writer can address its
// own durable delta directly, even while other historical months have work.
func (s *PebbleStore) buildLargeDelta(ctx context.Context, key []byte) error {
	if len(key) != 1+refSize || key[0] != 'D' {
		return errSegment
	}
	snap := s.db.NewSnapshot()
	defer snap.Close()
	raw, err := segmentGet(snap, key)
	if err != nil || raw == nil {
		return err
	}
	size, err := deltaContentSize(raw)
	if err != nil {
		return err
	}
	ref := readRef(key[1:])
	m := segmentMeta{month: searchMonth(ref.ts), size: uint64(size)}
	return s.publishSegment(ctx, snap, m, []segmentDoc{{ref, raw}}, nil, nil, nil)
}

// markSegmentDelete is called under commitMu in the same indexed batch as
// the primary deletion. The owner record includes the dead-row threshold, so
// sparse deletions on a busy month do not repeatedly rebuild a full segment.
func (s *PebbleStore) markSegmentDelete(b *pebble.Batch, rev uint64) error {
	okey := segKey('O', rev)
	owner, err := segmentGet(b, okey)
	if err != nil || owner == nil {
		return err
	}
	if len(owner) != 12 {
		return errSegment
	}
	id := binary.BigEndian.Uint64(owner)
	cutoff := binary.BigEndian.Uint32(owner[8:])
	countKey := segKey('y', id)
	prev, err := segmentGet(b, countKey)
	if err != nil {
		return err
	}
	count := uint32(1)
	if prev != nil {
		if len(prev) != 4 {
			return errSegment
		}
		count += binary.BigEndian.Uint32(prev)
	}
	if err = b.Delete(okey, nil); err != nil {
		return err
	}
	if err = b.Set(binary.BigEndian.AppendUint64(segKey('x', id), rev), nil, nil); err != nil {
		return err
	}
	if err = b.Set(countKey, binary.BigEndian.AppendUint32(nil, count), nil); err != nil {
		return err
	}
	if count == cutoff {
		return b.Set(segKey('X', id), nil, nil)
	}
	return nil
}

func (s *PebbleStore) mergeSegments(ctx context.Context) (bool, error) {
	snap := s.db.NewSnapshot()
	defer snap.Close()
	var job []byte
	var ids []uint64
	// Each ready pair is posted directly. Empty or old months cost no scans.
	for _, p := range []byte{'J', 'X'} {
		it, err := segPrefixIter(ctx, snap, []byte{p})
		if err != nil {
			return false, err
		}
		if it.First() {
			key := it.Key()
			if len(key) != 9 {
				it.Close()
				return false, errSegment
			}
			job = bytes.Clone(key)
			ids = append(ids, binary.BigEndian.Uint64(key[1:]))
			if p == 'J' {
				value, err := it.ValueAndErr()
				if err != nil {
					it.Close()
					return false, err
				}
				if len(value) != 8 {
					it.Close()
					return false, errSegment
				}
				ids = append(ids, binary.BigEndian.Uint64(value))
			}
		}
		err = it.Error()
		it.Close()
		if err != nil {
			return false, err
		}
		if job != nil {
			break
		}
	}
	if job == nil {
		return false, nil
	}
	return s.mergeSegmentJob(ctx, snap, ids, job)
}

func writeReferences(ctx context.Context, b *pebble.Batch, m segmentMeta, docs []segmentDoc) error {
	meta := binary.BigEndian.AppendUint64(nil, m.month)
	meta = binary.BigEndian.AppendUint64(meta, m.size)
	meta = binary.BigEndian.AppendUint32(meta, uint32(len(docs)))
	meta = binary.BigEndian.AppendUint64(meta, m.maxTS)
	if err := b.Set(segKey('s', m.id), meta, nil); err != nil {
		return err
	}
	page := make([]byte, 0, refsPerBlock*refSize)
	for start := 0; start < len(docs); start += refsPerBlock {
		if err := ctx.Err(); err != nil {
			return err
		}
		page = page[:0]
		for _, d := range docs[start:min(len(docs), start+refsPerBlock)] {
			page = refBytes(page, d.ref)
		}
		if err := b.Set(segmentPage(m.id, start/refsPerBlock), page, nil); err != nil {
			return err
		}
	}
	return nil
}

func retireSegment(ctx context.Context, b *pebble.Batch, snap *pebble.Snapshot, m segmentMeta) error {
	dict, err := segmentGet(snap, segKey('A', m.id))
	if err != nil {
		return err
	}
	if len(dict) == 0 {
		return errSegment
	}
	var prefix uint64
	for len(dict) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		delta, n := binary.Uvarint(dict)
		if n <= 0 || delta == 0 || delta > 0x3ffff || prefix > 0x3ffff-delta {
			return errSegment
		}
		prefix += delta
		dict = dict[n:]
		if err = b.Delete(gramKey(uint32(prefix), m.maxTS, m.id), nil); err != nil {
			return err
		}
	}
	for _, p := range []byte{'A', 's', 'y', 'X'} {
		if err = b.Delete(segKey(p, m.id), nil); err != nil {
			return err
		}
	}
	for _, p := range []byte{'h', 'x', 'P'} {
		k := segKey(p, m.id)
		if err = b.DeleteRange(k, prefixSuccessor(k), nil); err != nil {
			return err
		}
	}
	return nil
}

// The frozen input is already in descending delta-key order. One key-only
// iterator under commitMu reconciles it with concurrent deletes and newer
// writes without a random point lookup of every pending content value.
func (s *PebbleStore) removeFrozenDelta(ctx context.Context, b *pebble.Batch, docs []segmentDoc, revoked map[uint64]bool) (int64, int64, error) {
	keyFor := func(d segmentDoc) []byte { return deltaKey(d.ref.ts, d.ref.id, d.ref.rev) }
	first, last := keyFor(docs[len(docs)-1]), keyFor(docs[0])
	it, err := s.db.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: first, UpperBound: prefixSuccessor(last)})
	if err != nil {
		return 0, 0, err
	}
	defer it.Close()
	var removed, removedBytes int64
	ok := it.Last()
	for _, d := range docs {
		key := keyFor(d)
		if ok && bytes.Compare(it.Key(), key) > 0 {
			ok = it.SeekLT(append(key, 0))
		}
		if !ok || !bytes.Equal(it.Key(), key) {
			revoked[d.ref.rev] = true
			continue
		}
		if err := b.Delete(key, nil); err != nil {
			return 0, 0, err
		}
		queued, size, err := deltaQueueWeight(d.content)
		if err != nil {
			return 0, 0, err
		}
		if queued == 0 {
			if err = b.Delete([]byte{'L'}, nil); err != nil {
				return 0, 0, err
			}
		}
		removed += queued
		removedBytes += size
		ok = it.Prev()
	}
	return removed, removedBytes, it.Error()
}

func (s *PebbleStore) publishSegment(ctx context.Context, snap *pebble.Snapshot, m segmentMeta, docs []segmentDoc, old []segmentMeta, job []byte, remap []segmentRemap) error {
	m.docs = len(docs)
	if m.docs > maxSegmentDocs || (m.docs > 1 && m.size > maxSegmentBytes) {
		return fmt.Errorf("%w: build bounds exceeded", errSegment)
	}
	b := s.db.NewBatch()
	defer b.Close()
	if len(docs) > 0 {
		var err error
		m.maxTS = docs[0].ref.ts
		m.id, err = nextSegmentID(snap)
		if err != nil {
			return err
		}
		if err = writeReferences(ctx, b, m, docs); err != nil {
			return err
		}
		if len(old) > 0 {
			err = s.segmentBuilder.mergePages(ctx, snap, b, m, remap)
		} else {
			err = s.segmentBuilder.write(ctx, snap, b, m, docs)
		}
		if err != nil {
			return err
		}
		if err = b.Set([]byte{'S'}, binary.BigEndian.AppendUint64(nil, m.id), nil); err != nil {
			return err
		}
	}
	for _, source := range old {
		if err := retireSegment(ctx, b, snap, source); err != nil {
			return err
		}
	}
	if job != nil {
		if err := b.Delete(job, nil); err != nil {
			return err
		}
	}

	// Only the index worker changes segment ownership or assigns segment IDs.
	// Mutations can delete revisions during the build. Reconcile those under
	// commitMu before the atomic swap so a deletion cannot recreate an owner.
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	revoked := make(map[uint64]bool)
	for _, source := range old {
		it, err := segPrefixIter(ctx, s.db, segKey('x', source.id))
		if err != nil {
			return err
		}
		for ok := it.First(); ok; ok = it.Next() {
			k := it.Key()
			if len(k) != 17 {
				it.Close()
				return errSegment
			}
			revoked[binary.BigEndian.Uint64(k[9:])] = true
		}
		err = it.Error()
		it.Close()
		if err != nil {
			return err
		}
	}
	var removed, removedBytes int64
	if len(old) == 0 {
		var err error
		removed, removedBytes, err = s.removeFrozenDelta(ctx, b, docs, revoked)
		if err != nil {
			return err
		}
	}
	dead := uint32(0)
	cutoff := uint32((len(docs) + 3) / 4)
	owner := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, m.id), cutoff)
	for _, d := range docs {
		ref := d.ref
		if !revoked[ref.rev] {
			if err := b.Set(segKey('O', ref.rev), owner, nil); err != nil {
				return err
			}
		} else {
			dead++
			if err := b.Set(binary.BigEndian.AppendUint64(segKey('x', m.id), ref.rev), nil, nil); err != nil {
				return err
			}
		}
	}
	if dead > 0 {
		if err := b.Set(segKey('y', m.id), binary.BigEndian.AppendUint32(nil, dead), nil); err != nil {
			return err
		}
		if dead >= cutoff {
			if err := b.Set(segKey('X', m.id), nil, nil); err != nil {
				return err
			}
		}
	}
	// Small segments wait by month and occupancy tier. A matching arrival
	// pairs them and removes the waiting slot. Full segments need no queue.
	var waitingRemoved []byte
	for _, source := range old {
		k := waitingKey(source)
		val, err := segmentGet(s.db, k)
		if err != nil {
			return err
		}
		if val != nil && len(val) != 8 {
			return errSegment
		}
		if val != nil && binary.BigEndian.Uint64(val) == source.id {
			if err = b.Delete(k, nil); err != nil {
				return err
			}
			waitingRemoved = k
		}
	}
	if len(docs) > 0 {
		if s.canPair(m) {
			k := waitingKey(m)
			var val []byte
			var err error
			if !bytes.Equal(k, waitingRemoved) {
				val, err = segmentGet(s.db, k)
				if err != nil {
					return err
				}
			}
			if val == nil {
				if err = b.Set(k, binary.BigEndian.AppendUint64(nil, m.id), nil); err != nil {
					return err
				}
			} else {
				if len(val) != 8 {
					return errSegment
				}
				if err = b.Set(segKey('J', m.id), val, nil); err != nil {
					return err
				}
				if err = b.Delete(k, nil); err != nil {
					return err
				}
			}
		}
	}
	// A published segment replaces precisely the deltas that generated it in
	// this atomic batch. Losing its unsynced WAL tail restores those deltas.
	// A later synchronous user mutation also syncs all preceding index updates.
	if err := b.Commit(pebble.NoSync); err != nil {
		return err
	}
	if len(old) == 0 {
		if removed > 0 {
			s.finishPendingMonth(m.month, docs[0].ref.ts, removed, removedBytes)
		} else {
			s.pendingMu.Lock()
			s.notifySpace()
			s.pendingMu.Unlock()
		}
	}
	return nil
}
