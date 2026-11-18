package pebbledb

import (
	"encoding/binary"
	"errors"
	"io"
	"slices"

	"fiatjaf.com/nostr"
	"github.com/cockroachdb/pebble/v2"
)

const (
	pfxLocator     = 'e'
	pfxBody        = 'v'
	pfxPubkey      = 'p'
	pfxPubkeyKnd   = 'c'
	pfxKind        = 'k'
	pfxTag         = 't'
	pfxReplace     = 'r'
	pfxHLL         = 'H'
	pfxCounter     = 'N'
	pfxRevision    = 'R'
	idLen          = 32
	tsLen          = 8
	tailLen        = tsLen + idLen
	secondsPerDay  = 86400
	secondsPerHour = 3600
)

func locatorKey(id []byte) []byte         { return append([]byte{pfxLocator}, id...) }
func bodyKey(ts uint64, id []byte) []byte { return appendTail(timePrefix(), ts, id) }
func timePrefix() []byte                  { return []byte{pfxBody} }
func pubkeyPrefix(pk []byte) []byte       { return append([]byte{pfxPubkey}, pk...) }

func pubkeyKindPrefix(pk []byte, kind uint32) []byte {
	return binary.BigEndian.AppendUint32(append([]byte{pfxPubkeyKnd}, pk...), kind)
}

func kindPrefix(kind uint32) []byte {
	return binary.BigEndian.AppendUint32([]byte{pfxKind}, kind)
}

func appendString(key []byte, value string) []byte {
	key = binary.BigEndian.AppendUint32(key, uint32(len(value)))
	return append(key, value...)
}

func tagPrefix(name, value string) []byte {
	return appendString(appendString([]byte{pfxTag}, name), value)
}

// Plain saves of replaceable kinds also populate this index. Each entry is
// one version; ReplaceEvent can therefore return every superseded event.
func replacePrefix(ev *nostr.Event) []byte {
	key := binary.BigEndian.AppendUint32(append([]byte{pfxReplace}, ev.PubKey[:]...), uint32(ev.Kind))
	if ev.Kind.IsAddressable() {
		key = appendString(key, ev.Tags.GetD())
	}
	return key
}

func appendTail(prefix []byte, ts uint64, id []byte) []byte {
	key := make([]byte, len(prefix), len(prefix)+tailLen)
	copy(key, prefix)
	key = binary.BigEndian.AppendUint64(key, ts)
	return append(key, id...)
}

func prefixSuccessor(prefix []byte) []byte {
	next := slices.Clone(prefix)
	for i := len(next) - 1; i >= 0; i-- {
		next[i]++
		if next[i] != 0 {
			return next[:i+1]
		}
	}
	return nil
}

func timeBounds(prefix []byte, since, until int64) ([]byte, []byte) {
	return bucketBounds(prefix, uint64(since), uint64(until))
}

func bucketBounds(prefix []byte, start, end uint64) ([]byte, []byte) {
	lower := binary.BigEndian.AppendUint64(slices.Clone(prefix), start)
	if end == ^uint64(0) {
		return lower, prefixSuccessor(prefix)
	}
	return lower, binary.BigEndian.AppendUint64(slices.Clone(prefix), end+1)
}

func indexKeysFor(ev *nostr.Event, indexedTag func(string) bool) [][]byte {
	ts, id, kind := uint64(ev.CreatedAt), ev.ID[:], uint32(ev.Kind)
	keys := make([][]byte, 0, 4+len(ev.Tags))
	keys = append(keys, appendTail(pubkeyPrefix(ev.PubKey[:]), ts, id),
		appendTail(pubkeyKindPrefix(ev.PubKey[:], kind), ts, id),
		appendTail(kindPrefix(kind), ts, id))
	if ev.Kind.IsReplaceable() || ev.Kind.IsAddressable() {
		keys = append(keys, appendTail(replacePrefix(ev), ts, id))
	}
	seen := make(map[[2]string]struct{})
	for _, tag := range ev.Tags {
		if len(tag) < 2 || !indexedTag(tag[0]) {
			continue
		}
		pair := [2]string{tag[0], tag[1]}
		if _, ok := seen[pair]; ok {
			continue
		}
		seen[pair] = struct{}{}
		keys = append(keys, appendTail(tagPrefix(tag[0], tag[1]), ts, id))
	}
	return keys
}

const (
	counterKindDay = iota + 1
	counterDay
	counterKindHour
	counterHour
	counterAuthorKind
)

func dayOf(ts int64) uint64  { return uint64(ts) / secondsPerDay }
func hourOf(ts int64) uint64 { return uint64(ts) / secondsPerHour }
func kindDayCounterPrefix(kind uint32) []byte {
	return binary.BigEndian.AppendUint32([]byte{pfxCounter, counterKindDay}, kind)
}
func dayCounterPrefix() []byte { return []byte{pfxCounter, counterDay} }
func kindHourCounterPrefix(kind uint32) []byte {
	return binary.BigEndian.AppendUint32([]byte{pfxCounter, counterKindHour}, kind)
}
func hourCounterPrefix() []byte { return []byte{pfxCounter, counterHour} }
func pkKindCounterKey(pk []byte, kind uint32) []byte {
	return binary.BigEndian.AppendUint32(append([]byte{pfxCounter, counterAuthorKind}, pk...), kind)
}
func counterKey(prefix []byte, bucket uint64) []byte {
	return binary.BigEndian.AppendUint64(slices.Clone(prefix), bucket)
}
func enc64(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }
func dec64(v []byte) int64 { return int64(binary.BigEndian.Uint64(v)) }

func hllKey(tag byte, kind uint32, ref []byte) []byte {
	return append(binary.BigEndian.AppendUint32([]byte{pfxHLL, tag}, kind), ref...)
}

func hexDecode32(s string) ([]byte, bool) {
	if len(s) != 64 {
		return nil, false
	}
	ref, err := nostr.HexDecodeString(s)
	return ref, err == nil
}

const (
	hllDense  = 0
	hllSparse = 1
)

// CounterMerger combines signed rollup deltas and sparse NIP-45 register
// updates during reads and compactions. Its name identifies the disk format.
var CounterMerger = &pebble.Merger{
	Name: "nostr-pebbledb3-format4",
	Merge: func(key, value []byte) (pebble.ValueMerger, error) {
		if len(key) == 0 {
			return nil, errors.New("pebbledb: missing merge key")
		}
		var m pebble.ValueMerger
		switch key[0] {
		case pfxCounter:
			m = new(counterSum)
		case pfxHLL:
			m = new(hllRegisters)
		default:
			return nil, errors.New("pebbledb: unknown merge key")
		}
		return m, m.MergeNewer(value)
	},
}

type counterSum int64

func (m *counterSum) MergeNewer(value []byte) error {
	if len(value) != 8 {
		return errors.New("pebbledb: invalid counter delta")
	}
	*m += counterSum(dec64(value))
	return nil
}
func (m *counterSum) MergeOlder(value []byte) error          { return m.MergeNewer(value) }
func (m *counterSum) Finish(bool) ([]byte, io.Closer, error) { return enc64(int64(*m)), nil, nil }

type hllRegisters [256]byte

func (m *hllRegisters) MergeNewer(value []byte) error {
	switch {
	case len(value) == 3 && value[0] == hllSparse:
		i := value[1]
		m[i] = max(m[i], value[2])
	case len(value) == 257 && value[0] == hllDense:
		for i, v := range value[1:] {
			m[i] = max(m[i], v)
		}
	default:
		return errors.New("pebbledb: invalid HLL operand")
	}
	return nil
}
func (m *hllRegisters) MergeOlder(value []byte) error { return m.MergeNewer(value) }
func (m *hllRegisters) Finish(bool) ([]byte, io.Closer, error) {
	return append([]byte{hllDense}, m[:]...), nil, nil
}
