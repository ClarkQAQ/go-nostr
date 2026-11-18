package pebbledb

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"math/bits"
	"slices"

	"github.com/cockroachdb/pebble/v2"
)

// Terms with the same prefix share one temporal index entry. Inside a page,
// only suffixes that occur consume posting slots. Many rare byte trigrams in
// one long document have identical ordinal lists and share one payload.
const (
	maxInlinePosting   = 1024
	maxGramPagePayload = 4096
)

// An exact unigram directory costs at most 256 keys per segment and lets an
// absent short pattern skip every segment with a single seek.
func termPage(g uint32) uint32 {
	if g>>24 == 1 {
		return 1<<16 | g&0xff
	}
	return g >> 8
}

func overflowPostingKey(segment uint64, prefix uint32, slot byte) []byte {
	return append(binary.BigEndian.AppendUint32(segKey('P', segment), prefix), slot)
}

func slotWidth(n int) int {
	switch {
	case n == 1:
		return 0
	case n <= 2:
		return 1
	case n <= 4:
		return 2
	case n <= 16:
		return 4
	default:
		return 8
	}
}

func suffixBytes(n int) int {
	if n == 256 {
		return 0
	}
	return min(n, 32)
}

const postingCheckpoint = 16

var gramPageHashSeed = maphash.MakeSeed()

type gramPageWriter struct{ scratch, records, page []byte }

func suffixMembership(dst []byte, suffixes []byte) []byte {
	n := len(suffixes)
	switch {
	case n <= 32:
		return append(dst, suffixes...)
	case n == 256:
		return dst
	default:
		start := len(dst)
		dst = append(dst, make([]byte, 32)...)
		for _, s := range suffixes {
			dst[start+int(s)/8] |= 1 << (s % 8)
		}
		return dst
	}
}

// All suffixes of a one-document segment use one universal posting.
func (w *gramPageWriter) writeSingle(b *pebble.Batch, m segmentMeta, prefix uint32, suffixes []byte) error {
	w.page = append(w.page[:0], byte(len(suffixes)-1), 0, 1)
	w.page = suffixMembership(w.page, suffixes)
	w.page = append(w.page, postingAll)
	return b.Set(gramKey(prefix, m.maxTS, m.id), w.page, nil)
}

// The page shares its document count, and stores one offset per group of 16
// self-delimiting lists. Singleton and universal lists need no separate body.
func (w *gramPageWriter) write(b *pebble.Batch, m segmentMeta, prefix uint32, suffixes []byte, lists [][]uint16) error {
	if m.docs == 1 {
		return w.writeSingle(b, m, prefix, suffixes)
	}
	var buckets [512]uint16
	var slots [256]byte
	var ends [257]int
	w.records = w.records[:0]
	count := 0
	for i, ord := range lists {
		w.scratch = appendPosting(w.scratch[:0], ord, m.docs)
		pos := int(maphash.Bytes(gramPageHashSeed, w.scratch) & 511)
		for {
			entry := int(buckets[pos])
			if entry == 0 {
				slots[i] = byte(count)
				count++
				buckets[pos] = uint16(count)
				w.records = append(w.records, w.scratch...)
				ends[count] = len(w.records)
				break
			}
			if bytes.Equal(w.scratch, w.records[ends[entry-1]:ends[entry]]) {
				slots[i] = byte(entry - 1)
				break
			}
			pos = (pos + 1) & 511
		}
	}
	n := len(suffixes)
	w.page = append(w.page[:0], byte(n-1), byte(count-1))
	w.page = binary.AppendUvarint(w.page, uint64(m.docs))
	w.page = suffixMembership(w.page, suffixes)
	width := slotWidth(count)
	if width > 0 {
		base := len(w.page)
		w.page = append(w.page, make([]byte, (n*width+7)/8)...)
		for i, slot := range slots[:n] {
			w.page[base+i*width/8] |= slot << uint(i*width%8)
		}
	}
	base := len(w.page)
	w.page = append(w.page, make([]byte, 2*((count-1)/postingCheckpoint))...)
	start := len(w.page)
	for slot := 0; slot < count; slot++ {
		if slot > 0 && slot%postingCheckpoint == 0 {
			binary.LittleEndian.PutUint16(w.page[base+2*(slot/postingCheckpoint-1):], uint16(len(w.page)-start))
		}
		raw := w.records[ends[slot]:ends[slot+1]]
		if len(raw) > maxInlinePosting || len(w.page)-start+len(raw) > maxGramPagePayload {
			if err := b.Set(overflowPostingKey(m.id, prefix, byte(slot)), raw, nil); err != nil {
				return err
			}
			w.page = append(w.page, postingExternal)
		} else {
			w.page = append(w.page, raw...)
		}
	}
	return b.Set(gramKey(prefix, m.maxTS, m.id), w.page, nil)
}

type gramPage struct {
	n, lists, width, docs             int
	members, slots, checkpoints, data []byte
}

func openGramPage(raw []byte) (gramPage, error) {
	if len(raw) < 2 {
		return gramPage{}, errSegment
	}
	p := gramPage{n: int(raw[0]) + 1, lists: int(raw[1]) + 1}
	if p.lists > p.n {
		return gramPage{}, errSegment
	}
	docs, h := binary.Uvarint(raw[2:])
	if h <= 0 || docs == 0 || docs > maxSegmentDocs {
		return gramPage{}, errSegment
	}
	p.docs = int(docs)
	p.width = slotWidth(p.lists)
	base := 2 + h
	start := base + suffixBytes(p.n)
	slotEnd := start + (p.n*p.width+7)/8
	payload := slotEnd + 2*((p.lists-1)/postingCheckpoint)
	if payload >= len(raw) || len(raw)-payload > maxGramPagePayload+256 {
		return gramPage{}, errSegment
	}
	p.members = raw[base:start]
	p.slots = raw[start:slotEnd]
	p.checkpoints = raw[slotEnd:payload]
	p.data = raw[payload:]
	return p, nil
}

func (p gramPage) slot(suffix byte) (int, bool) {
	var rank int
	switch {
	case p.n == 256:
		rank = int(suffix)
	case p.n <= 32:
		var found bool
		rank, found = slices.BinarySearch(p.members, suffix)
		if !found {
			return 0, false
		}
	default:
		index := int(suffix) / 8
		mask := byte(1 << (suffix % 8))
		if p.members[index]&mask == 0 {
			return 0, false
		}
		rank = bits.OnesCount8(p.members[index] & (mask - 1))
		for _, v := range p.members[:index] {
			rank += bits.OnesCount8(v)
		}
	}
	if rank >= p.n {
		return p.lists, true
	} // invalid membership; validated by posting()
	if p.width == 0 {
		return 0, true
	}
	bit := rank * p.width
	slot := p.slots[bit/8] >> uint(bit%8)
	return int(slot) & ((1 << p.width) - 1), true
}
func (p gramPage) posting(slot int) ([]byte, error) {
	if slot < 0 || slot >= p.lists {
		return nil, errSegment
	}
	pos := 0
	if group := slot / postingCheckpoint; group != 0 {
		pos = int(binary.LittleEndian.Uint16(p.checkpoints[2*(group-1):]))
	}
	for i := 0; i <= slot%postingCheckpoint; i++ {
		if pos >= len(p.data) {
			return nil, errSegment
		}
		n, err := postingLength(p.data[pos:])
		if err != nil {
			return nil, err
		}
		if i == slot%postingCheckpoint {
			val := p.data[pos : pos+n]
			if n == 1 && val[0] == postingExternal {
				return nil, nil
			}
			return val, nil
		}
		pos += n
	}
	return nil, errSegment
}
