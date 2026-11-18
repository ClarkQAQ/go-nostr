package pebbledb

import (
	"bytes"
	"container/heap"
	"context"
	"math/bits"
	"slices"

	"github.com/cockroachdb/pebble/v2"
)

// Many revisions with the same CreatedAt can put every segment of a month
// on the heap. The query layer continues on the same snapshot's body index
// when this bound is reached, retaining the output order and scan budget.
const maxActiveSearchSegments = 128

type gramStream struct {
	g        uint32
	suffixes []byte
	it       *pebble.Iterator
}
type blockMatches struct {
	id    uint64
	mask  []uint64
	word  int
	count int
	block int
	page  []byte
	ref   searchRef
}

func (m *blockMatches) advance(r *pebble.Snapshot, lo, hi uint64, step func() error) (bool, error) {
	for m.word < len(m.mask) {
		w := m.mask[m.word]
		if w == 0 {
			m.word++
			continue
		}
		if err := step(); err != nil {
			return false, err
		}
		ord := m.word*64 + bits.TrailingZeros64(w)
		m.mask[m.word] &= w - 1
		block := ord / refsPerBlock
		if m.page == nil || block != m.block {
			p, err := segmentGet(r, segmentPage(m.id, block))
			if err != nil {
				return false, err
			}
			if len(p) != refSize*min(refsPerBlock, m.count-block*refsPerBlock) {
				return false, errSegment
			}
			m.page = p
			m.block = block
		}
		m.ref = readRef(m.page[(ord%refsPerBlock)*refSize:])
		if m.ref.ts < lo {
			return false, nil
		}
		if m.ref.ts <= hi {
			return true, nil
		}
	}
	return false, nil
}

type matchHeap []*blockMatches

func (h matchHeap) Len() int           { return len(h) }
func (h matchHeap) Less(i, j int) bool { return newerRef(h[i].ref, h[j].ref) }
func (h matchHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *matchHeap) Push(v any)        { *h = append(*h, v.(*blockMatches)) }
func (h *matchHeap) Pop() any {
	old := *h
	n := len(old) - 1
	item := old[n]
	old[n] = nil
	*h = old[:n]
	return item
}

// The upper bound on the next unopened segment is its latest event timestamp.
// It lets a small-limit search return immediately once all unseen segments
// are older, including when a single month contains thousands of segments.
// Compare the unaligned heads before seeking. Even a rare query whose terms
// occur in disjoint older segments can return a known newer hit immediately.
func gramHeads(streams []gramStream) (least []byte, aligned bool, err error) {
	aligned = true
	for _, s := range streams {
		if !s.it.Valid() {
			return nil, false, s.it.Error()
		}
		k := s.it.Key()
		if len(k) < 8 {
			return nil, false, errSegment
		}
		pos := k[4:]
		if least == nil {
			least = pos
			continue
		}
		cmp := bytes.Compare(pos, least)
		if cmp != 0 {
			aligned = false
		}
		if cmp < 0 {
			least = pos
		}
	}
	return least, aligned, nil
}
func seekGrams(streams []gramStream, least []byte, step func() error) error {
	for _, s := range streams {
		if bytes.Compare(s.it.Key()[4:], least) <= 0 {
			continue
		}
		if err := step(); err != nil {
			return err
		}
		upper := gramPrefix(s.g)
		upper = append(upper, least...)
		upper = append(upper, 0)
		if !s.it.SeekLT(upper) {
			return s.it.Error()
		}
	}
	return nil
}

func readPostings(snap *pebble.Snapshot, streams []gramStream, step func() error) (*blockMatches, error) {
	_, id, err := gramPosition(streams[0].it.Key()[4:])
	if err != nil {
		return nil, err
	}
	m := &blockMatches{id: id}
	type probe struct {
		raw  []byte
		page uint32
		slot int
	}
	var buffer [8]probe
	probes := buffer[:0]
	for _, s := range streams {
		if err := step(); err != nil {
			return nil, err
		}
		raw, err := s.it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		page, err := openGramPage(raw)
		if err != nil {
			return nil, err
		}
		if m.count != 0 && m.count != page.docs {
			return nil, errSegment
		}
		m.count = page.docs
		var seen [256]bool
		for _, suffix := range s.suffixes {
			slot, ok := page.slot(suffix)
			if !ok {
				return nil, nil
			}
			if slot >= page.lists {
				return nil, errSegment
			}
			if seen[slot] {
				continue
			}
			seen[slot] = true
			raw, err := page.posting(slot)
			if err != nil {
				return nil, err
			}
			probes = append(probes, probe{raw, s.g, slot})
		}
	}
	// Test inline postings first. A missing suffix or empty intersection then
	// avoids pulling unrelated, potentially much larger external lists.
	slices.SortFunc(probes, func(a, b probe) int {
		if len(a.raw) == 0 {
			if len(b.raw) == 0 {
				return 0
			}
			return 1
		}
		if len(b.raw) == 0 {
			return -1
		}
		return len(a.raw) - len(b.raw)
	})
	for _, p := range probes {
		raw := p.raw
		var mask []uint64
		var err error
		if len(raw) == 0 {
			if err = step(); err != nil {
				return nil, err
			}
			value, closer, err := snap.Get(overflowPostingKey(m.id, p.page, byte(p.slot)))
			if err != nil {
				return nil, err
			}
			mask, err = postingBits(value, m.count, step)
			closer.Close()
			if err != nil {
				return nil, err
			}
		} else {
			mask, err = postingBits(raw, m.count, step)
			if err != nil {
				return nil, err
			}
		}
		if m.mask == nil {
			m.mask = mask
			continue
		}
		var nonempty uint64
		for pos := range mask {
			if pos != 0 && pos%32 == 0 {
				if err := step(); err != nil {
					return nil, err
				}
			}
			m.mask[pos] &= mask[pos]
			nonempty |= m.mask[pos]
		}
		if nonempty == 0 {
			return nil, nil
		}
	}
	return m, nil
}

func (s *PebbleStore) searchCandidates(ctx context.Context, snap *pebble.Snapshot, pattern string, lo, hi uint64, step func() error, yield func(searchRef) bool) (result error) {
	if lo > hi || pattern == "" {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var streams []gramStream
	defer func() {
		for _, s := range streams {
			if err := s.it.Close(); result == nil {
				result = err
			}
		}
	}()
	upperTS := nextSearchMonth(hi)
	for _, term := range queryGrams(pattern) {
		g := termPage(term)
		existing := slices.IndexFunc(streams, func(s gramStream) bool { return s.g == g })
		if existing >= 0 {
			streams[existing].suffixes = append(streams[existing].suffixes, byte(term))
			continue
		}
		lower := appendOrderedUint(gramPrefix(g), lo)
		upper := appendOrderedUint(gramPrefix(g), upperTS)
		it, err := snap.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: lower, UpperBound: upper})
		if err != nil {
			return err
		}
		streams = append(streams, gramStream{g, []byte{byte(term)}, it})
		it.Last()
	}
	pendingLo := segKey('D', lo)
	pendingHi := prefixSuccessor(segKey('D', hi))
	pending, err := snap.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: pendingLo, UpperBound: pendingHi})
	if err != nil {
		return err
	}
	defer func() {
		if err := pending.Close(); result == nil {
			result = err
		}
	}()
	pending.Last()
	var gramPos []byte
	var aligned bool
	refresh := true
	var active matchHeap
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hasDelta := pending.Valid()
		var delta searchRef
		if hasDelta {
			k := pending.Key()
			if len(k) != 1+refSize {
				return errSegment
			}
			delta = readRef(k[1:])
		} else if err := pending.Error(); err != nil {
			return err
		}
		deltaFirst := hasDelta && (len(active) == 0 || newerRef(delta, active[0].ref))
		var newest uint64
		if deltaFirst {
			newest = delta.ts
		} else if len(active) > 0 {
			newest = active[0].ref.ts
		}
		if refresh {
			gramPos, aligned, err = gramHeads(streams)
			if err != nil {
				return err
			}
			refresh = false
		}
		if gramPos != nil {
			maxTS, _, err := gramPosition(gramPos)
			if err != nil {
				return err
			}
			if (!hasDelta && len(active) == 0) || maxTS >= newest {
				if !aligned {
					if err := seekGrams(streams, gramPos, step); err != nil {
						return err
					}
					refresh = true
					continue
				}
				m, err := readPostings(snap, streams, step)
				if err != nil {
					return err
				}
				if m != nil {
					ok, err := m.advance(snap, lo, hi, step)
					if err != nil {
						return err
					}
					if ok {
						if len(active) >= maxActiveSearchSegments {
							return errSearchFanout
						}
						heap.Push(&active, m)
					}
				}
				streams[0].it.Prev()
				refresh = true
				continue
			}
		}
		if deltaFirst {
			if err := step(); err != nil {
				return err
			}
			raw, err := pending.ValueAndErr()
			if err != nil {
				return err
			}
			match, err := pendingCandidate(raw, pattern)
			if err != nil {
				return err
			}
			if match && !yield(delta) {
				return nil
			}
			pending.Prev()
		} else if len(active) > 0 {
			m := active[0]
			if !yield(m.ref) {
				return nil
			}
			ok, err := m.advance(snap, lo, hi, step)
			if err != nil {
				return err
			}
			if ok {
				heap.Fix(&active, 0)
			} else {
				heap.Pop(&active)
			}
		} else {
			return nil
		}
	}
}
