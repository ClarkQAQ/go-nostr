package pebbledb

import (
	"context"
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/cockroachdb/pebble/v2"
)

// ordinal stores the new ordinal plus one, or zero for a deleted revision.
type segmentRemap struct {
	source  segmentMeta
	ordinal []uint32
	pages   []uint32
}

func readPageDictionary(snap *pebble.Snapshot, id uint64) ([]uint32, error) {
	raw, err := segmentGet(snap, segKey('A', id))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, errSegment
	}
	var pages []uint32
	var prefix uint32
	for len(raw) > 0 {
		d, n := binary.Uvarint(raw)
		if n <= 0 || d == 0 || d > 0x3ffff-uint64(prefix) {
			return nil, errSegment
		}
		prefix += uint32(d)
		pages = append(pages, prefix)
		raw = raw[n:]
	}
	return pages, nil
}

func (s *PebbleStore) mergeSegmentJob(ctx context.Context, snap *pebble.Snapshot, ids []uint64, job []byte) (bool, error) {
	type row struct {
		ref             searchRef
		source, ordinal int
	}
	var rows []row
	var target segmentMeta
	var sources []segmentMeta
	maps := make([]segmentRemap, len(ids))
	for i, id := range ids {
		m, err := getSegmentMeta(snap, id)
		if err != nil {
			return false, err
		}
		if i > 0 && m.month != target.month {
			return false, errSegment
		}
		sources = append(sources, m)
		target.month = m.month
		dead := make(map[uint64]bool)
		it, err := segPrefixIter(ctx, snap, segKey('x', id))
		if err != nil {
			return false, err
		}
		for ok := it.First(); ok; ok = it.Next() {
			k := it.Key()
			if len(k) != 17 {
				it.Close()
				return false, errSegment
			}
			dead[binary.BigEndian.Uint64(k[9:])] = true
		}
		err = it.Error()
		it.Close()
		if err != nil {
			return false, err
		}
		r := &maps[i]
		r.source = m
		r.ordinal = make([]uint32, m.docs)
		r.pages, err = readPageDictionary(snap, id)
		if err != nil {
			return false, err
		}
		start := len(rows)
		for pos := 0; pos < m.docs; pos += refsPerBlock {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			page, err := segmentGet(snap, segmentPage(id, pos/refsPerBlock))
			if err != nil {
				return false, err
			}
			n := min(m.docs-pos, refsPerBlock)
			if len(page) != refSize*n {
				return false, errSegment
			}
			for j := 0; j < n; j++ {
				ref := readRef(page[j*refSize:])
				if !dead[ref.rev] {
					rows = append(rows, row{ref, i, pos + j})
				}
			}
		}
		// A partial vacuum conservatively keeps the old byte bound for future pairing.
		if len(rows) > start {
			target.size += m.size
		}
	}
	slices.SortFunc(rows, func(a, b row) int {
		if newerRef(a.ref, b.ref) {
			return -1
		}
		if newerRef(b.ref, a.ref) {
			return 1
		}
		return 0
	})
	docs := make([]segmentDoc, len(rows))
	for index, r := range rows {
		docs[index].ref = r.ref
		maps[r.source].ordinal[r.ordinal] = uint32(index + 1)
	}
	if err := s.publishSegment(ctx, snap, target, docs, sources, job, maps); err != nil {
		return false, err
	}
	return true, nil
}

// Decode a source list once even when several suffixes share its payload.
func (r *segmentRemap) readPage(snap *pebble.Snapshot, prefix uint32, lists *[256][]uint16) error {
	m := r.source
	raw, err := segmentGet(snap, gramKey(prefix, m.maxTS, m.id))
	if err != nil {
		return err
	}
	p, err := openGramPage(raw)
	if err != nil || p.docs != m.docs {
		return errSegment
	}
	var mapped [256][]uint16
	for slot := 0; slot < p.lists; slot++ {
		posting, err := p.posting(slot)
		if err != nil {
			return err
		}
		if posting == nil {
			posting, err = segmentGet(snap, overflowPostingKey(m.id, prefix, byte(slot)))
			if err != nil {
				return err
			}
		}
		mask, err := postingBits(posting, m.docs, nil)
		if err != nil {
			return err
		}
		for i, word := range mask {
			for word != 0 {
				old := i*64 + bits.TrailingZeros64(word)
				if n := r.ordinal[old]; n > 0 {
					mapped[slot] = append(mapped[slot], uint16(n-1))
				}
				word &= word - 1
			}
		}
	}
	appendSuffix := func(s byte) error {
		slot, ok := p.slot(s)
		if !ok {
			return nil
		}
		if slot >= p.lists {
			return errSegment
		}
		a, b := lists[s], mapped[slot]
		if len(a) == 0 {
			lists[s] = b
			return nil
		}
		if len(b) > 0 {
			// Other suffixes may reference either source slice.
			joined := make([]uint16, 0, len(a)+len(b))
			joined = append(joined, a...)
			joined = append(joined, b...)
			slices.Sort(joined)
			lists[s] = joined
		}
		return nil
	}
	if p.n <= 32 {
		for _, s := range p.members {
			if err := appendSuffix(s); err != nil {
				return err
			}
		}
	} else {
		for s := 0; s < 256; s++ {
			if err := appendSuffix(byte(s)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *segmentBuilder) mergePages(ctx context.Context, snap *pebble.Snapshot, batch *pebble.Batch, m segmentMeta, remap []segmentRemap) error {
	var dict []byte
	var prev uint32
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		prefix := uint32(1 << 24)
		for _, r := range remap {
			if len(r.pages) > 0 {
				prefix = min(prefix, r.pages[0])
			}
		}
		if prefix == 1<<24 {
			break
		}
		var lists [256][]uint16
		for i := range remap {
			r := &remap[i]
			if len(r.pages) > 0 && r.pages[0] == prefix {
				if err := r.readPage(snap, prefix, &lists); err != nil {
					return err
				}
				r.pages = r.pages[1:]
			}
		}
		var suffixes [256]byte
		n := 0
		for s, list := range lists {
			if len(list) > 0 {
				suffixes[n] = byte(s)
				lists[n] = list
				n++
			}
		}
		if n > 0 {
			if err := b.encoder.write(batch, m, prefix, suffixes[:n], lists[:n]); err != nil {
				return err
			}
			dict = binary.AppendUvarint(dict, uint64(prefix-prev))
			prev = prefix
		}
	}
	if len(dict) == 0 {
		return errSegment
	}
	return batch.Set(segKey('A', m.id), dict, nil)
}
