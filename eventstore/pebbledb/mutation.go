package pebbledb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"fiatjaf.com/nostr/eventstore/codec/betterbinary"
	"fiatjaf.com/nostr/nip45"
	"fiatjaf.com/nostr/nip45/hyperloglog"
	"github.com/cockroachdb/pebble/v2"
)

type mutationKind uint8

const (
	saveEvent mutationKind = iota
	replaceEvent
	deleteEvent
)

type mutationRequest struct {
	kind     mutationKind
	id       nostr.ID
	event    nostr.Event
	body     []byte // 8 bytes reserved for the revision, then betterbinary
	keys     [][]byte
	reply    chan mutationResult
	large    largeDescriptor
	oversize bool
	inserted bool
}

type mutationResult struct {
	deleted []nostr.Event
	err     error
}

// SaveEvent stores an event and returns eventstore.ErrDupEvent if its ID already exists.
func (s *PebbleStore) SaveEvent(ctx context.Context, event nostr.Event) error {
	_, err := s.submitMutation(ctx, saveEvent, event, event.ID, true)
	return err
}

func (s *PebbleStore) ReplaceEvent(ctx context.Context, event nostr.Event) ([]nostr.Event, error) {
	mode := saveEvent
	if event.Kind.IsReplaceable() || event.Kind.IsAddressable() {
		mode = replaceEvent
	}
	return s.submitMutation(ctx, mode, event, event.ID, false)
}

func (s *PebbleStore) DeleteEvent(ctx context.Context, id nostr.ID) error {
	_, err := s.submitMutation(ctx, deleteEvent, nostr.Event{}, id, false)
	return err
}

func (s *PebbleStore) submitMutation(ctx context.Context, kind mutationKind, ev nostr.Event, id nostr.ID, reportDuplicate bool) (deleted []nostr.Event, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.enter(); err != nil {
		return nil, err
	}
	defer s.leave()
	req := &mutationRequest{kind: kind, event: ev, id: id, reply: make(chan mutationResult, 1)}
	published := false
	if kind != deleteEvent {
		if ev.CreatedAt < 0 {
			return nil, ErrInvalidTimestamp
		}
		size := len(ev.Content)
		if size > s.opts.MaxContentBytes {
			return nil, fmt.Errorf("pebbledb: %d content bytes exceed configured maximum %d", size, s.opts.MaxContentBytes)
		}
		req.oversize = int64(size) > s.opts.MaxPendingBytes
		var release func()
		if req.oversize {
			release, err = s.admitLarge(ctx)
		} else {
			release, err = s.reservePending(ctx, int64(size))
		}
		if err != nil {
			return nil, err
		}
		defer release()
		if size > betterbinary.MaxContentSize {
			req.large.size = uint32(size)
		}
		req.body, err = marshalMutationBody(ev, req.large)
		if err != nil {
			return nil, err
		}
		if req.large.size != 0 {
			// A large duplicate can be acknowledged at this read without
			// staging its entire body. The writer checks again for races.
			if kind == saveEvent {
				raw, c, err := s.db.Get(locatorKey(id[:]))
				if err == nil {
					valid := len(raw) == 16
					if err := c.Close(); err != nil {
						return nil, err
					}
					if !valid {
						return nil, errors.New("pebbledb: invalid event locator")
					}
					s.stats.dup.Add(1)
					if req.oversize {
						if err := s.syncLargeIndex(); err != nil {
							return nil, err
						}
					}
					if reportDuplicate {
						return nil, eventstore.ErrDupEvent
					}
					return nil, nil
				}
				if !errors.Is(err, pebble.ErrNotFound) {
					return nil, err
				}
			}
			req.large, err = s.stageLarge(ctx, ev.Content)
			defer func() {
				if !published {
					if cleanupErr := s.discardLargeStage(req.large); cleanupErr != nil {
						if err == eventstore.ErrDupEvent {
							err = cleanupErr
						} else {
							err = errors.Join(err, cleanupErr)
						}
					}
				}
			}()
			if err != nil {
				return nil, err
			}
			copy(req.body[len(req.body)-len(req.large.token):], req.large.token[:])
		}
		req.keys = indexKeysFor(&ev, s.indexedTag)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.done:
		return nil, ErrClosed
	case s.writes <- req:
	}
	// Once admitted, the writer determines the outcome independently of
	// cancellation. The slot for an oversized write spans index publication.
	result := <-req.reply
	published = result.err == nil && req.inserted
	if result.err == nil && req.oversize {
		if published {
			if err = s.finishLargeIndex(context.Background()); err != nil {
				return result.deleted, fmt.Errorf("pebbledb: event %s committed; full-text index pending: %w", id.Hex(), err)
			}
		}
		if err := s.syncLargeIndex(); err != nil {
			return result.deleted, err
		}
	}
	if result.err == nil && reportDuplicate && !published {
		return nil, eventstore.ErrDupEvent
	}
	return result.deleted, result.err
}

type mutationWriter struct {
	store    *PebbleStore
	revision uint64
	loaded   bool
}

func (s *PebbleStore) runWriter() {
	w := mutationWriter{store: s}
	group := make([]*mutationRequest, 0, min(s.opts.WriteGroupMax, 128))
	for first := range s.writes {
		group = append(group[:0], first)
		size := len(first.body)
	collect:
		for len(group) < s.opts.WriteGroupMax && size < 4<<20 {
			select {
			case req, ok := <-s.writes:
				if !ok {
					break collect
				}
				group = append(group, req)
				size += len(req.body)
			default:
				break collect
			}
		}
		results, err := w.commit(group)
		for i, req := range group {
			if err != nil {
				req.reply <- mutationResult{err: err}
			} else {
				req.reply <- results[i]
			}
		}
		clear(group)
	}
}

type mutationGroup struct {
	journal                     []byte
	s                           *PebbleStore
	batch                       *pebble.Batch
	counters                    map[rollup]int64
	locations                   map[nostr.ID]eventLocation
	locatorIter                 *pebble.Iterator
	reuseLocator                bool
	revision                    uint64
	stored, duplicates, deleted int64
	pending                     map[uint64]pendingMonth
}

func (w *mutationWriter) commit(requests []*mutationRequest) ([]mutationResult, error) {
	s := w.store
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if s.opts.SyncMode == SyncModeInterval {
		s.pendingMu.Lock()
		err := s.syncErr
		s.pendingMu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	if !w.loaded {
		data, closer, err := s.db.Get([]byte{pfxRevision})
		switch {
		case err == nil:
			if len(data) != 8 {
				closer.Close()
				return nil, errors.New("pebbledb: invalid revision")
			}
			w.revision = binary.BigEndian.Uint64(data)
			closer.Close()
		case errors.Is(err, pebble.ErrNotFound):
			w.revision = 0
		default:
			return nil, err
		}
		if s.membership.bits != nil && s.membership.covered != w.revision {
			// A failed Commit may already be visible. Its exact outcome is
			// reconstructed from durable state before permitting a negative.
			if err := s.recoverMembership(); err != nil {
				return nil, err
			}
		}
		w.loaded = true
	}
	// A group of plain saves only consults the locator overlay. Avoid
	// building a skiplist over every body, delta and secondary index entry.
	var batch *pebble.Batch
	if slices.ContainsFunc(requests, func(req *mutationRequest) bool { return req.kind != saveEvent }) {
		batch = s.db.NewIndexedBatch()
	} else {
		batch = s.db.NewBatch()
	}
	g := mutationGroup{s: s, batch: batch, revision: w.revision,
		counters: make(map[rollup]int64), locations: make(map[nostr.ID]eventLocation, len(requests))}
	defer g.batch.Close()
	g.reuseLocator = len(requests) > 1
	defer func() {
		if g.locatorIter != nil {
			_ = g.locatorIter.Close()
		}
	}()
	results := make([]mutationResult, len(requests))
	for i, req := range requests {
		var err error
		results[i].deleted, err = g.apply(req)
		if err != nil {
			return nil, err
		}
	}
	if g.revision != w.revision {
		if err := s.membership.prepare(g.batch, g.revision, g.journal); err != nil {
			return nil, err
		}
		if err := g.batch.Set([]byte{pfxRevision}, binary.BigEndian.AppendUint64(nil, g.revision), nil); err != nil {
			return nil, err
		}
	}
	for key, delta := range g.counters {
		if delta != 0 {
			if err := g.batch.Merge(key.key(), enc64(delta), nil); err != nil {
				return nil, err
			}
		}
	}
	if g.batch.Count() > 0 {
		if err := g.batch.Commit(s.writeOptions()); err != nil {
			w.loaded = false
			return nil, err
		}
		if s.opts.SyncMode == SyncModeInterval {
			s.walDirty.Store(true)
		}
	}
	if len(g.journal) > 0 {
		s.membership.committed(g.revision)
	}
	w.revision = g.revision
	s.stats.stored.Add(g.stored)
	s.stats.dup.Add(g.duplicates)
	s.stats.deleted.Add(g.deleted)
	s.commitPending(g.pending)
	return results, nil
}

type eventLocation struct {
	id      nostr.ID
	ts, rev uint64
}

func (g *mutationGroup) locate(id nostr.ID) (eventLocation, bool, error) {
	// The iterator sees the database as of the start of this group. An
	// earlier request in the same group can have inserted or deleted the ID.
	if loc, changed := g.locations[id]; changed {
		return loc, loc.rev != 0, nil
	}
	if m := &g.s.membership; m.bits != nil && !m.maybe(membershipDigest(id)) {
		return eventLocation{}, false, nil
	}
	key := locatorKey(id[:])
	var value []byte
	if g.reuseLocator {
		if g.locatorIter == nil {
			it, err := g.s.db.NewIter(&pebble.IterOptions{
				LowerBound: []byte{pfxLocator}, UpperBound: []byte{pfxLocator + 1},
				UseL6Filters: true,
			})
			if err != nil {
				return eventLocation{}, false, err
			}
			g.locatorIter = it
		}
		it := g.locatorIter
		if !it.SeekPrefixGE(key) || !bytes.Equal(it.Key(), key) {
			return eventLocation{}, false, it.Error()
		}
		var err error
		value, err = it.ValueAndErr()
		if err != nil {
			return eventLocation{}, false, err
		}
	} else {
		v, closer, err := g.s.db.Get(key)
		if errors.Is(err, pebble.ErrNotFound) {
			return eventLocation{}, false, nil
		}
		if err != nil {
			return eventLocation{}, false, err
		}
		defer closer.Close()
		value = v
	}
	if len(value) != 16 {
		return eventLocation{}, false, errors.New("pebbledb: invalid event locator")
	}
	return eventLocation{id, binary.BigEndian.Uint64(value[:8]), binary.BigEndian.Uint64(value[8:])}, true, nil
}

func (g *mutationGroup) apply(req *mutationRequest) ([]nostr.Event, error) {
	loc, exists, err := g.locate(req.id)
	if err != nil {
		return nil, err
	}
	switch req.kind {
	case deleteEvent:
		if exists {
			_, err = g.remove(loc, false)
		}
		return nil, err
	case saveEvent:
		if exists {
			g.duplicates++
			return nil, nil
		}
		return nil, g.insert(req)
	default:
		if exists {
			stored, err := g.readEvent(loc)
			if err != nil {
				return nil, err
			}
			if !stored.Kind.IsReplaceable() && !stored.Kind.IsAddressable() {
				g.duplicates++
				return nil, nil
			}
			req.event = stored
		}
		return g.replace(req, exists)
	}
}

func (g *mutationGroup) replace(req *mutationRequest, exists bool) ([]nostr.Event, error) {
	prefix := replacePrefix(&req.event)
	it, err := g.batch.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixSuccessor(prefix)})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var old []eventLocation
	foundID := false
	for ok := it.Last(); ok; ok = it.Prev() {
		g.s.stats.scanned.Add(1)
		key := it.Key()
		if len(key) != len(prefix)+tailLen {
			return nil, errors.New("pebbledb: invalid replacement index key")
		}
		tail := key[len(prefix):]
		ts := binary.BigEndian.Uint64(tail[:8])
		id := nostr.ID(tail[8:])
		if id == req.id {
			foundID = true
			continue
		}
		previous := nostr.Event{CreatedAt: nostr.Timestamp(ts), ID: id}
		if !nostr.IsOlder(previous, req.event) {
			return nil, nil
		}
		value, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		if len(value) != 8 {
			return nil, errors.New("pebbledb: invalid replacement revision")
		}
		old = append(old, eventLocation{id, ts, binary.BigEndian.Uint64(value)})
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if foundID != exists {
		return nil, errors.New("pebbledb: replacement locator mismatch")
	}
	var deleted []nostr.Event
	for _, loc := range old {
		ev, err := g.remove(loc, true)
		if err != nil {
			return nil, err
		}
		deleted = append(deleted, ev)
	}
	if exists {
		g.duplicates++
		return deleted, nil
	}
	return deleted, g.insert(req)
}

func (g *mutationGroup) insert(req *mutationRequest) error {
	if g.revision == math.MaxUint64 {
		return errors.New("pebbledb: revision space exhausted")
	}
	g.revision++
	ev := &req.event
	ts := uint64(ev.CreatedAt)
	binary.BigEndian.PutUint64(req.body[:8], g.revision)
	loc := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, ts), g.revision)
	if err := g.batch.Set(locatorKey(ev.ID[:]), loc, nil); err != nil {
		return err
	}
	if err := g.batch.Set(bodyKey(ts, ev.ID[:]), req.body, nil); err != nil {
		return err
	}
	for _, key := range req.keys {
		var value []byte
		if key[0] == pfxReplace {
			value = req.body[:8]
		}
		if err := g.batch.Set(key, value, nil); err != nil {
			return err
		}
	}
	if req.large.size != 0 {
		if err := g.batch.Delete(req.large.key('b'), nil); err != nil {
			return err
		}
	}
	if len(ev.Content) > 0 {
		key := deltaKey(ts, ev.ID, g.revision)
		if err := setDelta(g.batch, key, ev.Content, req.large, req.oversize); err != nil {
			return err
		}
		if req.oversize {
			if err := g.batch.Set([]byte{'L'}, key, nil); err != nil {
				return err
			}
		} else {
			g.notePending(ts, 1, int64(len(ev.Content)))
		}
	}
	if err := addHLLMerges(g.batch, ev); err != nil {
		return err
	}
	if m := &g.s.membership; m.bits != nil {
		digest := membershipDigest(ev.ID)
		m.add(digest)
		g.journal = binary.BigEndian.AppendUint64(g.journal, digest)
	}
	g.locations[ev.ID] = eventLocation{id: ev.ID, ts: ts, rev: g.revision}
	g.bump(ev, 1)
	g.stored++
	req.inserted = true
	return nil
}

func (g *mutationGroup) readEvent(loc eventLocation) (nostr.Event, error) {
	ev, _, err := g.readStored(loc, false)
	return ev, err
}

func (g *mutationGroup) readStored(loc eventLocation, full bool) (nostr.Event, largeDescriptor, error) {
	var ev nostr.Event
	value, closer, err := g.batch.Get(bodyKey(loc.ts, loc.id[:]))
	if err != nil {
		return ev, largeDescriptor{}, err
	}
	defer closer.Close()
	if len(value) < 8 || binary.BigEndian.Uint64(value) != loc.rev {
		return ev, largeDescriptor{}, errors.New("pebbledb: inconsistent body revision")
	}
	meta, d, err := splitStoredBody(value)
	if err != nil {
		return ev, d, err
	}
	g.s.stats.loaded.Add(1)
	if err := betterbinary.Unmarshal(meta, &ev); err != nil {
		return ev, d, err
	}
	if ev.ID != loc.id || uint64(ev.CreatedAt) != loc.ts {
		return ev, d, errors.New("pebbledb: inconsistent body identity")
	}
	if full && d.size != 0 {
		ev.Content, err = materializeLarge(context.Background(), g.batch, d)
	}
	return ev, d, err
}

func (g *mutationGroup) remove(loc eventLocation, returnContent bool) (nostr.Event, error) {
	ev, d, err := g.readStored(loc, returnContent)
	if err != nil {
		return ev, err
	}
	if d.size != 0 {
		prefix := d.key('B')
		if err := g.batch.DeleteRange(prefix, prefixSuccessor(prefix), nil); err != nil {
			return ev, err
		}
	}
	if err := g.batch.Delete(bodyKey(loc.ts, loc.id[:]), nil); err != nil {
		return ev, err
	}
	if err := g.batch.Delete(locatorKey(loc.id[:]), nil); err != nil {
		return ev, err
	}
	for _, idx := range indexKeysFor(&ev, g.s.indexedTag) {
		if err := g.batch.Delete(idx, nil); err != nil {
			return ev, err
		}
	}
	if d.size != 0 || len(ev.Content) > 0 {
		delta := deltaKey(loc.ts, loc.id, loc.rev)
		raw, closer, err := g.batch.Get(delta)
		switch {
		case err == nil:
			docs, size, weightErr := deltaQueueWeight(raw)
			closer.Close()
			if weightErr != nil {
				return ev, weightErr
			}
			if docs != 0 {
				g.notePending(loc.ts, -docs, -size)
			}
			if docs == 0 {
				if err := g.batch.Delete([]byte{'L'}, nil); err != nil {
					return ev, err
				}
			}
			if err := g.batch.Delete(delta, nil); err != nil {
				return ev, err
			}
		case errors.Is(err, pebble.ErrNotFound):
			if err := g.s.markSegmentDelete(g.batch, loc.rev); err != nil {
				return ev, err
			}
		default:
			return ev, err
		}
	}
	g.bump(&ev, -1)
	g.locations[ev.ID] = eventLocation{}
	g.deleted++
	return ev, nil
}

// A group accumulates typed counter deltas and encodes each nonzero key
// once, even if every event falls within the same kind and UTC hour.
type rollup struct {
	family byte
	kind   uint32
	bucket uint64
	author nostr.PubKey
}

func (r rollup) key() []byte {
	switch r.family {
	case counterKindDay:
		return counterKey(kindDayCounterPrefix(r.kind), r.bucket)
	case counterDay:
		return counterKey(dayCounterPrefix(), r.bucket)
	case counterKindHour:
		return counterKey(kindHourCounterPrefix(r.kind), r.bucket)
	case counterHour:
		return counterKey(hourCounterPrefix(), r.bucket)
	default:
		return pkKindCounterKey(r.author[:], r.kind)
	}
}

func (g *mutationGroup) bump(ev *nostr.Event, amount int64) {
	kind, day, hour := uint32(ev.Kind), dayOf(int64(ev.CreatedAt)), hourOf(int64(ev.CreatedAt))
	g.counters[rollup{family: counterKindDay, kind: kind, bucket: day}] += amount
	g.counters[rollup{family: counterDay, bucket: day}] += amount
	g.counters[rollup{family: counterKindHour, kind: kind, bucket: hour}] += amount
	g.counters[rollup{family: counterHour, bucket: hour}] += amount
	g.counters[rollup{family: counterAuthorKind, kind: kind, author: ev.PubKey}] += amount
}

func addHLLMerges(batch *pebble.Batch, ev *nostr.Event) error {
	for target := range nip45.HyperLogLogTargetsForEventWithTags(*ev) {
		ref, ok := hexDecode32(target.Ref)
		if !ok {
			continue
		}
		index, level := hyperloglog.RegisterForPubkey(ev.PubKey, target.Offset)
		operand := [3]byte{hllSparse, index, level}
		if err := batch.Merge(hllKey(target.TagKey[0], uint32(ev.Kind), ref), operand[:], nil); err != nil {
			return err
		}
	}
	return nil
}
