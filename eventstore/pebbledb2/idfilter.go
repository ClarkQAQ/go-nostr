package pebbledb

import (
	"encoding/binary"
	"sync/atomic"

	"fiatjaf.com/nostr"
)

// idFilter is an append-only membership filter over stored event ids. It
// exists to skip the per-event dedup point lookup: bits are only ever set,
// never cleared, so "absent" means the id was never written, while "maybe
// present" costs one Pebble Get. False positives therefore only cost
// performance, never correctness, and a filter that outgrows its budget
// degrades gracefully instead of needing a rebuild.
//
// The id space is split into 256 slices selected by the first id byte so
// concurrent writers (one per write shard) touch disjoint cache lines.
// Event ids are SHA-256 digests, so their bytes can be used directly as hash
// material — no mixing function is needed.
type idFilter struct {
	slices []idFilterSlice
	mask   uint64
	bits   int64
}

type idFilterSlice struct {
	words []atomic.Uint64
}

// idFilterProbes is the number of bits set/tested per id. Six probes is the
// optimum for the default eight bits per id, giving a ~2% false positive
// rate at capacity.
const idFilterProbes = 6

const idFilterSlices = 256

// newIDFilter allocates a filter sized by a memory budget, aiming for eight
// bits per id (size bytes therefore hold size ids at ~2% false positives).
// Per-slice bit counts are rounded up to a power of two so probing is a mask
// instead of a modulo.
func newIDFilter(size int64) *idFilter {
	words := uint64(1)
	for words*64*idFilterSlices < uint64(size)*8 {
		words <<= 1
	}
	f := &idFilter{
		slices: make([]idFilterSlice, idFilterSlices),
		mask:   words*64 - 1,
		bits:   int64(words * 64 * idFilterSlices),
	}
	for i := range f.slices {
		f.slices[i].words = make([]atomic.Uint64, words)
	}
	return f
}

func (f *idFilter) add(id nostr.ID) {
	sl := &f.slices[id[0]]
	h1 := binary.LittleEndian.Uint64(id[8:16])
	h2 := binary.LittleEndian.Uint64(id[16:24]) | 1
	for i := uint64(0); i < idFilterProbes; i++ {
		bit := (h1 + i*h2) & f.mask
		w := &sl.words[bit>>6]
		mask := uint64(1) << (bit & 63)
		for {
			old := w.Load()
			if old&mask != 0 {
				break
			}
			if w.CompareAndSwap(old, old|mask) {
				break
			}
		}
	}
}

func (f *idFilter) maybeContains(id nostr.ID) bool {
	sl := &f.slices[id[0]]
	h1 := binary.LittleEndian.Uint64(id[8:16])
	h2 := binary.LittleEndian.Uint64(id[16:24]) | 1
	for i := uint64(0); i < idFilterProbes; i++ {
		bit := (h1 + i*h2) & f.mask
		if sl.words[bit>>6].Load()&(uint64(1)<<(bit&63)) == 0 {
			return false
		}
	}
	return true
}

// memoryBytes reports the filter's memory footprint.
func (f *idFilter) memoryBytes() int64 { return f.bits / 8 }
