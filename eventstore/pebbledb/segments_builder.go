package pebbledb

import (
	"context"
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/cockroachdb/pebble/v2"
)

const termPageCount = 256 + 256 + 65536

func pageIndex(prefix uint32) int {
	switch prefix >> 16 {
	case 1:
		return int(prefix & 255)
	case 2:
		return 256 + int(prefix&255)
	default:
		return 512 + int(prefix&65535)
	}
}

// Only the maintenance worker accesses the builder. Pages and posting storage
// are reused between batches. An outlier may use more scratch for that build
// but cannot increase the permanently retained working set.
type segmentBuilder struct {
	directory               []uint32
	pages                   [][256]uint32
	terms                   [][]uint16
	used                    []uint32
	termCount, ordinalBytes int
	singleton               [][4]uint64
	encoder                 gramPageWriter
	seenOne                 [256]uint16
	seenTwo                 [65536]uint16
}

func (b *segmentBuilder) add(g uint32, ord uint16) {
	p := termPage(g)
	idx := pageIndex(p)
	slot := b.directory[idx]
	if slot == 0 {
		b.used = append(b.used, p)
		slot = uint32(len(b.used))
		b.directory[idx] = slot
		if int(slot) > len(b.pages) {
			b.pages = append(b.pages, [256]uint32{})
		} else {
			clear(b.pages[slot-1][:])
		}
	}
	entry := &b.pages[slot-1][byte(g)]
	if *entry == 0 {
		b.termCount++
		*entry = uint32(b.termCount)
		if b.termCount > len(b.terms) {
			b.terms = append(b.terms, nil)
		} else {
			b.terms[b.termCount-1] = b.terms[b.termCount-1][:0]
		}
	}
	list := b.terms[*entry-1]
	if len(list) == 0 || list[len(list)-1] != ord {
		old := cap(list)
		list = append(list, ord)
		b.terms[*entry-1] = list
		b.ordinalBytes += 2 * (cap(list) - old)
	}
}
func (b *segmentBuilder) addSingle(g uint32) {
	p := termPage(g)
	mask := &b.singleton[pageIndex(p)]
	if *mask == ([4]uint64{}) {
		b.used = append(b.used, p)
	}
	suffix := byte(g)
	mask[int(suffix)/64] |= 1 << (suffix % 64)
}

// Unigrams and bigrams repeat heavily inside an event. Their fixed alphabets
// let one ordinal stamp skip repeated directory and posting-list lookups.
func (b *segmentBuilder) addDocumentChunk(w *gramWindow, chunk []byte, ord uint16) {
	tag := ord + 1
	for _, v := range chunk {
		c := segmentFold(v)
		if skip, gram := w.repeated(c); skip {
			if gram != 0 {
				b.add(gram, ord)
			}
			continue
		}
		w.roll = (w.roll<<8 | uint32(c)) & 0xffffff
		if b.seenOne[c] != tag {
			b.add(1<<24|uint32(c), ord)
			b.seenOne[c] = tag
		}
		if w.seen >= 1 {
			bi := uint16(w.roll)
			if b.seenTwo[bi] != tag {
				b.add(2<<24|uint32(bi), ord)
				b.seenTwo[bi] = tag
			}
		}
		if w.seen >= 2 {
			b.add(3<<24|w.roll, ord)
		} else {
			w.seen++
		}
	}
}

func (b *segmentBuilder) reset(single bool) {
	for _, p := range b.used {
		idx := pageIndex(p)
		if single {
			b.singleton[idx] = [4]uint64{}
		} else {
			b.directory[idx] = 0
		}
	}
	b.used = b.used[:0]
	b.termCount = 0
	const retain = 32 << 20
	if b.ordinalBytes+24*cap(b.terms)+1024*cap(b.pages) > retain {
		b.pages = nil
		b.terms = nil
		b.ordinalBytes = 0
	}
}
func (b *segmentBuilder) write(ctx context.Context, snap *pebble.Snapshot, batch *pebble.Batch, m segmentMeta, docs []segmentDoc) error {
	single := len(docs) == 1
	if single {
		if b.singleton == nil {
			b.singleton = make([][4]uint64, termPageCount)
		}
	} else if b.directory == nil {
		b.directory = make([]uint32, termPageCount)
	}
	defer b.reset(single)
	if !single {
		clear(b.seenOne[:])
		clear(b.seenTwo[:])
	}
	for i, d := range docs {
		if err := ctx.Err(); err != nil {
			return err
		}
		var w gramWindow
		ord := uint16(i)
		err := visitDeltaContent(ctx, snap, d.ref, d.content, func(chunk []byte) error {
			if single {
				w.add(chunk, b.addSingle)
				return ctx.Err()
			}
			b.addDocumentChunk(&w, chunk, ord)
			return ctx.Err()
		})
		if err != nil {
			return err
		}
	}
	slices.Sort(b.used)
	var dict []byte
	var prev uint32
	var suffixes [256]byte
	var lists [256][]uint16
	for _, p := range b.used {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := 0
		if single {
			for i, w := range b.singleton[pageIndex(p)] {
				for w != 0 {
					suffixes[n] = byte(i*64 + bits.TrailingZeros64(w))
					n++
					w &= w - 1
				}
			}
			if err := b.encoder.writeSingle(batch, m, p, suffixes[:n]); err != nil {
				return err
			}
		} else {
			page := &b.pages[b.directory[pageIndex(p)]-1]
			for suffix, idx := range page {
				if idx != 0 {
					suffixes[n] = byte(suffix)
					lists[n] = b.terms[idx-1]
					n++
				}
			}
			if err := b.encoder.write(batch, m, p, suffixes[:n], lists[:n]); err != nil {
				return err
			}
		}
		dict = binary.AppendUvarint(dict, uint64(p-prev))
		prev = p
	}
	return batch.Set(segKey('A', m.id), dict, nil)
}
