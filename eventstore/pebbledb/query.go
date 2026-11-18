package pebbledb

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strings"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore/codec/betterbinary"
	"github.com/cockroachdb/pebble/v2"
)

var errSearchFanout = errors.New("pebbledb: too many overlapping search segments")

// QueryEvents opens a single snapshot when iteration begins. Breaking the
// iteration releases its snapshot and all index cursors immediately.
func (s *PebbleStore) QueryEvents(ctx context.Context, f nostr.Filter, maxLimit int) iter.Seq2[nostr.Event, error] {
	return func(yield func(nostr.Event, error) bool) {
		snap, closeRead, err := s.readSnapshot(ctx)
		if err != nil {
			yield(nostr.Event{}, err)
			return
		}
		defer closeRead()
		s.stats.queries.Add(1)
		if f.LimitZero {
			return
		}
		limit, clamp := f.Limit, maxLimit
		if clamp == 0 {
			clamp = s.opts.MaxLimit
		}
		if clamp > 0 && (limit <= 0 || limit > clamp) {
			limit = clamp
		}
		q := newQuery(s, snap, ctx, f)
		defer q.record()
		stopped := false
		err = q.walk(true, func(ev nostr.Event) bool {
			stopped = !yield(ev, nil)
			if limit > 0 {
				limit--
				stopped = stopped || limit == 0
			}
			return !stopped
		})
		if err != nil && !stopped {
			yield(nostr.Event{}, err)
		}
	}
}

// CountEvents returns the exact number of matches independently of Limit.
func (s *PebbleStore) CountEvents(ctx context.Context, f nostr.Filter) (int64, error) {
	snap, closeRead, err := s.readSnapshot(ctx)
	if err != nil {
		return 0, err
	}
	defer closeRead()
	s.stats.counts.Add(1)
	q := newQuery(s, snap, ctx, f)
	defer q.record()
	if q.empty {
		return 0, nil
	}
	if n, ok, err := q.countCounters(); ok {
		return n, err
	}
	var n int64
	err = q.walk(false, func(nostr.Event) bool {
		n++
		return true
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

type query struct {
	s             *PebbleStore
	snap          *pebble.Snapshot
	ctx           context.Context
	f             nostr.Filter
	pattern       string
	lo, hi        uint64
	empty         bool
	scanned       int64
	authorSet     map[nostr.PubKey]struct{}
	counting      bool
	authorsOnly   bool
	searchBodies  *pebble.Iterator
	searchBodyKey [1 + tailLen]byte
}

func unique[T comparable](in []T) []T {
	if len(in) < 2 {
		return in
	}
	seen := make(map[T]struct{}, len(in))
	out := make([]T, 0, len(in))
	for _, v := range in {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	return out
}

func newQuery(s *PebbleStore, snap *pebble.Snapshot, ctx context.Context, f nostr.Filter) *query {
	q := &query{s: s, snap: snap, ctx: ctx, lo: uint64(max(f.Since, 0)), hi: math.MaxInt64}
	if f.Until > 0 {
		q.hi = uint64(f.Until)
	}
	q.empty = len(f.Search) > maxContentBytes || f.Until < 0 || q.hi < q.lo || (f.IDs != nil && len(f.IDs) == 0) ||
		(f.Authors != nil && len(f.Authors) == 0) || (f.Kinds != nil && len(f.Kinds) == 0)
	f.IDs = unique(f.IDs)
	f.Authors = unique(f.Authors)
	f.Kinds = unique(f.Kinds)
	if len(f.Tags) > 0 {
		tags := make(nostr.TagMap, len(f.Tags))
		for name, vals := range f.Tags {
			if len(vals) == 0 {
				q.empty = true
			}
			tags[name] = unique(vals)
		}
		f.Tags = tags
	}
	q.f = f
	if !q.empty {
		q.pattern = foldASCII(f.Search)
	}
	return q
}

func (q *query) step() error {
	if err := q.ctx.Err(); err != nil {
		return err
	}
	if q.scanned >= int64(q.s.opts.MaxScanKeys) {
		return ErrScanBudgetExceeded
	}
	q.scanned++
	return nil
}

func (q *query) record() { q.s.stats.scanned.Add(q.scanned) }

func (q *query) walk(needEvent bool, yield func(nostr.Event) bool) error {
	q.counting = !needEvent
	if q.empty {
		return nil
	}
	if len(q.f.IDs) > 0 {
		return q.ids(yield)
	}
	var driving string
	var tagValues []string
	for name, values := range q.f.Tags {
		if !q.s.indexedTag(name) {
			continue
		}
		if tagValues == nil || len(values) < len(tagValues) || (len(values) == len(tagValues) && name < driving) {
			driving, tagValues = name, values
		}
	}
	f := q.f
	var prefixes [][]byte
	switch {
	case len(f.Authors) > 0 && (tagValues == nil || len(f.Authors) <= len(tagValues)) &&
		(len(f.Authors) <= 64 || len(f.Kinds) == 0 || len(f.Kinds) >= len(f.Authors)):
		if len(f.Authors) > q.s.opts.MaxScanKeys {
			return ErrScanBudgetExceeded
		}
		// Avoid a Cartesian product of open iterators for a broad kind list.
		if len(f.Kinds) > 0 && len(f.Kinds) <= max(1, 64/len(f.Authors)) &&
			len(f.Kinds) <= q.s.opts.MaxScanKeys/len(f.Authors) {
			for _, author := range f.Authors {
				for _, kind := range f.Kinds {
					prefixes = append(prefixes, pubkeyKindPrefix(author[:], uint32(kind)))
				}
			}
			f.Kinds = nil
		} else {
			for _, author := range f.Authors {
				prefixes = append(prefixes, pubkeyPrefix(author[:]))
			}
		}
		f.Authors = nil
	case tagValues != nil:
		if len(tagValues) > q.s.opts.MaxScanKeys {
			return ErrScanBudgetExceeded
		}
		for _, v := range tagValues {
			prefixes = append(prefixes, tagPrefix(driving, v))
		}
		f.Tags = make(nostr.TagMap, len(q.f.Tags)-1)
		for name, vs := range q.f.Tags {
			if name != driving {
				f.Tags[name] = vs
			}
		}
	case q.pattern != "":
		return q.search(f, yield)
	case len(f.Kinds) > 0:
		if len(f.Kinds) > q.s.opts.MaxScanKeys {
			return ErrScanBudgetExceeded
		}
		for _, kind := range f.Kinds {
			prefixes = append(prefixes, kindPrefix(uint32(kind)))
		}
		f.Kinds = nil
	default:
		return q.timeline(f, nil, yield)
	}
	return q.indexes(prefixes, f, yield)
}

// Most indexed short literals occur verbatim. For mixed-case matches,
// compare folded candidate bytes in place instead of copying the full body.
func containsInlineLiteral(text, pattern string) bool {
	if len(pattern) < 2 || len(pattern) > 32 {
		return containsFolded(text, pattern)
	}
	if strings.Contains(text, pattern) {
		return true
	}
	if len(pattern) > len(text) {
		return false
	}
	hasLetter := false
	for i := range len(pattern) {
		if b := pattern[i]; b >= 'a' && b <= 'z' {
			hasLetter = true
			break
		}
	}
	if !hasLetter {
		return false
	}
	last := len(pattern) - 1
	for i := 0; i+len(pattern) <= len(text); i++ {
		if segmentFold(text[i]) != pattern[0] || segmentFold(text[i+last]) != pattern[last] {
			continue
		}
		j := 1
		for j < last && segmentFold(text[i+j]) == pattern[j] {
			j++
		}
		if j == last {
			return true
		}
	}
	return false
}

func hasResidual(f nostr.Filter) bool {
	return len(f.Authors) > 0 || len(f.Kinds) > 0 || len(f.Tags) > 0
}

// Decode predicates before materializing a chunked result. Count and
// rejected candidates only visit chunks needed by the literal matcher.
func (q *query) matchStored(value []byte, f nostr.Filter) (ev nostr.Event, matched bool, err error) {
	raw, d, err := splitStoredBody(value)
	if err != nil {
		return ev, false, err
	}
	q.s.stats.loaded.Add(1)
	needContent := !q.counting && !q.authorsOnly
	if !needContent && len(f.Tags) == 0 {
		if len(raw) < 81 {
			return ev, false, errors.New("pebbledb: truncated event header")
		}
		ev.PubKey = betterbinary.GetPubKey(raw)
		ev.Kind = betterbinary.GetKind(raw)
		if q.pattern != "" && d.size == 0 {
			contents, err := betterbinary.ContentBytes(raw)
			if err != nil {
				return ev, false, err
			}
			ev.Content = string(contents)
		}
	} else if err := betterbinary.Unmarshal(raw, &ev); err != nil {
		return ev, false, err
	}
	if !q.matchesFields(ev, f) {
		return ev, false, nil
	}
	if q.pattern != "" {
		if d.size == 0 {
			if !containsInlineLiteral(ev.Content, q.pattern) {
				return ev, false, nil
			}
		} else {
			matches, err := largeContains(q.ctx, q.snap, d, q.pattern, q.step)
			if err != nil || !matches {
				return ev, false, err
			}
		}
	}
	if needContent && d.size != 0 {
		ev.Content, err = materializeLarge(q.ctx, q.snap, d)
	}
	return ev, err == nil, err
}

func (q *query) accept(value []byte, f nostr.Filter, yield func(nostr.Event) bool) (bool, error) {
	ev, matched, err := q.matchStored(value, f)
	if err != nil {
		return false, err
	}
	return !matched || yield(ev), nil
}

func (q *query) fetch(ts uint64, id nostr.ID, rev *uint64, f nostr.Filter, yield func(nostr.Event) bool) (bool, error) {
	if rev != nil {
		// Refs arrive in descending body-key order. Reuse the snapshot's
		// iterator and its SST readers across the candidate stream.
		if q.searchBodies == nil {
			lower, upper := timeBounds(timePrefix(), int64(q.lo), int64(q.hi))
			it, err := q.snap.NewIterWithContext(q.ctx, &pebble.IterOptions{LowerBound: lower, UpperBound: upper})
			if err != nil {
				return false, err
			}
			q.searchBodies = it
			q.searchBodyKey[0] = pfxBody
		}
		key := q.searchBodyKey[:]
		binary.BigEndian.PutUint64(key[1:], ts)
		copy(key[9:], id[:])
		it := q.searchBodies
		if !it.SeekGE(key) || !bytes.Equal(it.Key(), key) {
			return true, it.Error()
		}
		value, err := it.ValueAndErr()
		if err != nil {
			return false, err
		}
		if len(value) < 8 {
			return false, errors.New("pebbledb: truncated body revision")
		}
		if binary.BigEndian.Uint64(value) != *rev {
			return true, nil
		}
		return q.accept(value, f, yield)
	}
	val, closer, err := q.snap.Get(bodyKey(ts, id[:]))
	if err != nil {
		return false, err
	}
	ev, matched, err := q.matchStored(val, f)
	closeErr := closer.Close()
	if err != nil {
		return false, err
	}
	if closeErr != nil {
		return false, closeErr
	}
	return !matched || yield(ev), nil
}

func (q *query) matchesFields(ev nostr.Event, f nostr.Filter) bool {
	// A broad author disjunction may instead drive from a small kind list.
	// Prepare its residual membership check once on the first candidate.
	if len(f.Authors) > 64 {
		if q.authorSet == nil {
			q.authorSet = make(map[nostr.PubKey]struct{}, len(f.Authors))
			for _, author := range f.Authors {
				q.authorSet[author] = struct{}{}
			}
		}
		if _, ok := q.authorSet[ev.PubKey]; !ok {
			return false
		}
		f.Authors = nil
	}
	return f.MatchesIgnoringTimestampConstraints(ev)
}

func (q *query) search(f nostr.Filter, yield func(nostr.Event) bool) (result error) {
	defer func() {
		if q.searchBodies != nil {
			if err := q.searchBodies.Close(); result == nil {
				result = err
			}
			q.searchBodies = nil
		}
	}()
	var firstErr error
	var last nostr.ID
	var lastTs uint64
	haveLast := false
	err := q.s.searchCandidates(q.ctx, q.snap, q.pattern, q.lo, q.hi, q.step, func(ref searchRef) bool {
		if haveLast && last == ref.id && lastTs == ref.ts {
			return true
		}
		more, err := q.fetch(ref.ts, ref.id, &ref.rev, f, func(ev nostr.Event) bool {
			haveLast, last, lastTs = true, ref.id, ref.ts
			return yield(ev)
		})
		if err != nil {
			firstErr = err
			return false
		}
		return more
	})
	if firstErr != nil {
		return firstErr
	}
	if errors.Is(err, errSearchFanout) {
		// Overlapping segments can have the same newest timestamp. Resume
		// below the last emitted event using this snapshot and scan budget.
		var before []byte
		if haveLast {
			before = bodyKey(lastTs, last[:])
		}
		return q.timeline(f, before, yield)
	}
	return err
}

func (q *query) timeline(f nostr.Filter, before []byte, yield func(nostr.Event) bool) error {
	lo, hi := timeBounds(timePrefix(), int64(q.lo), int64(q.hi))
	if before != nil {
		hi = before
	}
	it, err := q.snap.NewIterWithContext(q.ctx, &pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return err
	}
	defer it.Close()
	for valid := it.Last(); valid; valid = it.Prev() {
		if err := q.step(); err != nil {
			return err
		}
		if q.counting && !hasResidual(f) && q.pattern == "" {
			if !yield(nostr.Event{}) {
				break
			}
			continue
		}
		v, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		more, err := q.accept(v, f, yield)
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	return it.Error()
}

// Wide disjunctions share one iterator. Their heap retains a key prefix and
// one position per non-empty stream, without pinning SST blocks per branch.
const maxIndexIterators = 128

type indexHead struct {
	prefix []byte
	tail   [tailLen]byte
	it     *pebble.Iterator
}

func (head *indexHead) capture(it *pebble.Iterator, lo uint64) bool {
	key := it.Key()
	if len(key) != len(head.prefix)+tailLen || !bytes.HasPrefix(key, head.prefix) {
		return false
	}
	tail := key[len(head.prefix):]
	if binary.BigEndian.Uint64(tail) < lo {
		return false
	}
	copy(head.tail[:], tail)
	return true
}

type indexStreams []indexHead

func (h indexStreams) Len() int           { return len(h) }
func (h indexStreams) Less(i, j int) bool { return bytes.Compare(h[i].tail[:], h[j].tail[:]) > 0 }
func (h indexStreams) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *indexStreams) Push(v any)        { *h = append(*h, v.(indexHead)) }
func (h *indexStreams) Pop() any {
	old := *h
	last := old[len(old)-1]
	old[len(old)-1] = indexHead{}
	*h = old[:len(old)-1]
	return last
}

func (q *query) indexes(prefixes [][]byte, f nostr.Filter, yield func(nostr.Event) bool) (result error) {
	var h indexStreams
	var shared *pebble.Iterator
	var seek []byte
	if len(prefixes) > maxIndexIterators {
		it, err := q.snap.NewIterWithContext(q.ctx, nil)
		if err != nil {
			return err
		}
		shared = it
	}
	defer func() {
		if shared != nil {
			if err := shared.Close(); result == nil {
				result = err
			}
		} else {
			for _, source := range h {
				if err := source.it.Close(); result == nil {
					result = err
				}
			}
		}
	}()
	for _, p := range prefixes {
		// Each initial seek, including one into an empty OR branch, costs
		// work. A subsequent in-range result consumes one further step.
		if err := q.step(); err != nil {
			return err
		}
		head := indexHead{prefix: p}
		if shared != nil {
			seek = binary.BigEndian.AppendUint64(append(seek[:0], p...), q.hi+1)
			if shared.SeekLT(seek) && head.capture(shared, q.lo) {
				h = append(h, head)
			}
			if err := shared.Error(); err != nil {
				return err
			}
			continue
		}
		lo, hi := bucketBounds(p, q.lo, q.hi)
		it, err := q.snap.NewIterWithContext(q.ctx, &pebble.IterOptions{LowerBound: lo, UpperBound: hi})
		if err != nil {
			return err
		}
		head.it = it
		if it.Last() && head.capture(it, q.lo) {
			h = append(h, head)
		} else if err := it.Close(); err != nil {
			return err
		}
	}
	heap.Init(&h)
	var prev [tailLen]byte
	havePrev := false
	keysOnly := q.counting && !hasResidual(f) && q.pattern == ""
	for len(h) > 0 {
		if err := q.ctx.Err(); err != nil {
			return err
		}
		head := &h[0]
		if !havePrev || head.tail != prev {
			prev, havePrev = head.tail, true
			if keysOnly {
				if !yield(nostr.Event{}) {
					return nil
				}
			} else {
				ts, id := binary.BigEndian.Uint64(head.tail[:]), nostr.ID(head.tail[8:])
				more, err := q.fetch(ts, id, nil, f, yield)
				if err != nil {
					return err
				}
				if !more {
					return nil
				}
			}
		}
		it := head.it
		var valid bool
		if shared != nil {
			it = shared
			seek = append(append(seek[:0], head.prefix...), head.tail[:]...)
			valid = it.SeekLT(seek)
		} else {
			valid = it.Prev()
		}
		if valid && head.capture(it, q.lo) {
			if err := q.step(); err != nil {
				return err
			}
			if len(h) > 1 {
				heap.Fix(&h, 0)
			}
			continue
		}
		if err := it.Error(); err != nil {
			return err
		}
		heap.Pop(&h)
		if shared == nil {
			if err := it.Close(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (q *query) ids(yield func(nostr.Event) bool) error {
	f := q.f
	f.IDs = nil
	keysOnly := q.counting && !hasResidual(f) && q.pattern == ""
	var matches []searchRef
	for _, id := range q.f.IDs {
		if err := q.step(); err != nil {
			return err
		}
		value, c, err := q.snap.Get(locatorKey(id[:]))
		if errors.Is(err, pebble.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if len(value) != 16 {
			c.Close()
			return fmt.Errorf("pebbledb: invalid locator for %s", id.Hex())
		}
		ts := binary.BigEndian.Uint64(value)
		if err := c.Close(); err != nil {
			return err
		}
		if ts < q.lo || ts > q.hi {
			continue
		}
		if keysOnly {
			if !yield(nostr.Event{}) {
				return nil
			}
		} else {
			matches = append(matches, searchRef{ts: ts, id: id})
		}
	}
	slices.SortFunc(matches, func(a, b searchRef) int {
		if order := cmp.Compare(b.ts, a.ts); order != 0 {
			return order
		}
		return bytes.Compare(b.id[:], a.id[:])
	})
	for _, ref := range matches {
		if err := q.ctx.Err(); err != nil {
			return err
		}
		more, err := q.fetch(ref.ts, ref.id, nil, f, yield)
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	return nil
}
