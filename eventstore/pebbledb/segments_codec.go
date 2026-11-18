package pebbledb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"

	"fiatjaf.com/nostr"
)

type searchRef struct {
	ts  uint64
	id  nostr.ID
	rev uint64
}

func newerRef(a, b searchRef) bool {
	if a.ts != b.ts {
		return a.ts > b.ts
	}
	if cmp := bytes.Compare(a.id[:], b.id[:]); cmp != 0 {
		return cmp > 0
	}
	return a.rev > b.rev
}

var errSegment = errors.New("pebbledb: invalid search segment")

const (
	refSize         = 48
	refsPerBlock    = 64
	maxSegmentDocs  = 65535
	maxSegmentBytes = 4 << 20
)

// A Gregorian 400-year cycle contains 146097 days. Arithmetic on Unix days
// also handles timestamps beyond the internal Unix-second range of time.Time.
func searchMonth(ts uint64) uint64 {
	z := ts/86400 + 719468
	era, doe := z/146097, z%146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	return (era*400+yoe)*12 + mp + 2
}

// Return the next absolute UTC month boundary. Store timestamps fit int64.
func nextSearchMonth(ts uint64) uint64 {
	month := searchMonth(ts)
	lo, hi := ts/86400+1, ts/86400+32
	for lo < hi {
		mid := lo + (hi-lo)/2
		if searchMonth(mid*86400) == month {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo * 86400
}

func refBytes(b []byte, r searchRef) []byte {
	b = binary.BigEndian.AppendUint64(b, r.ts)
	b = append(b, r.id[:]...)
	return binary.BigEndian.AppendUint64(b, r.rev)
}
func readRef(b []byte) searchRef {
	return searchRef{binary.BigEndian.Uint64(b), nostr.ID(b[8:40]), binary.BigEndian.Uint64(b[40:48])}
}
func segKey(prefix byte, id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{prefix}, id)
}
func gramPrefix(g uint32) []byte {
	return []byte{'G', byte(g >> 16), byte(g >> 8), byte(g)}
}

// A big-endian magnitude preceded by its width preserves unsigned ordering.
func appendOrderedUint(buf []byte, v uint64) []byte {
	n := max(1, (bits.Len64(v)+7)/8)
	buf = append(buf, byte(n))
	for i := n - 1; i >= 0; i-- {
		buf = append(buf, byte(v>>uint(8*i)))
	}
	return buf
}
func orderedUint(b []byte) (uint64, []byte, bool) {
	if len(b) == 0 {
		return 0, nil, false
	}
	n := int(b[0])
	if n < 1 || n > 8 || len(b) <= n || (n > 1 && b[1] == 0) {
		return 0, nil, false
	}
	var v uint64
	for _, digit := range b[1 : 1+n] {
		v = v<<8 | uint64(digit)
	}
	return v, b[1+n:], true
}
func gramKey(g uint32, maxTS, id uint64) []byte {
	return appendOrderedUint(appendOrderedUint(gramPrefix(g), maxTS), id)
}
func gramPosition(b []byte) (ts, id uint64, err error) {
	ts, tail, ok := orderedUint(b)
	if !ok {
		return 0, 0, errSegment
	}
	id, tail, ok = orderedUint(tail)
	if !ok || len(tail) != 0 || id == 0 {
		return 0, 0, errSegment
	}
	return ts, id, nil
}

func segmentFold(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 32
	}
	return c
}

// Length is part of the token, so binary patterns containing NUL are distinct.
type gramWindow struct {
	roll   uint32
	seen   int
	run    uint32
	maxRun [256]uint8
}

// Folded text never has an uppercase ASCII byte. This reserved trigram page
// stores the thresholds met by a single repeated byte without widening keys.
func runGram(c byte, exponent uint8) uint32 {
	return 3<<24 | 'A'<<16 | uint32(c)<<8 | uint32(exponent)
}

// After the third equal byte all ordinary grams are already in the posting.
// Emit each power-of-two threshold at most once per byte and document.
func (w *gramWindow) repeated(c byte) (skip bool, gram uint32) {
	if w.seen == 0 || c != byte(w.roll) {
		w.run = 1
		return false, 0
	}
	w.run++
	if w.run < 4 {
		return false, 0
	}
	if w.run&(w.run-1) == 0 {
		exponent := uint8(bits.TrailingZeros32(w.run))
		if exponent > w.maxRun[c] {
			w.maxRun[c] = exponent
			return true, runGram(c, exponent)
		}
	}
	return true, 0
}
func (w *gramWindow) add(chunk []byte, visit func(uint32)) {
	for _, v := range chunk {
		c := segmentFold(v)
		if skip, gram := w.repeated(c); skip {
			if gram != 0 {
				visit(gram)
			}
			continue
		}
		w.roll = (w.roll<<8 | uint32(c)) & 0xffffff
		visit(1<<24 | (w.roll & 0xff))
		if w.seen >= 1 {
			visit(2<<24 | (w.roll & 0xffff))
		}
		if w.seen >= 2 {
			visit(3<<24 | w.roll)
		} else {
			w.seen++
		}
	}
}

func longestQueryRun(pattern string) (byte, int) {
	var longestByte, current byte
	var longest, run int
	for i := 0; i < len(pattern); i++ {
		c := segmentFold(pattern[i])
		if c != current {
			current = c
			run = 0
		}
		run++
		if run > longest {
			longestByte, longest = c, run
		}
	}
	return longestByte, longest
}

func queryGrams(pattern string) []uint32 {
	n := min(3, len(pattern))
	if n == 0 {
		return nil
	}
	last := len(pattern) - n
	const probes = 8
	out := make([]uint32, 0, min(last+1, probes))
	var impliedTrigram uint32
	if len(pattern) >= 4 {
		c, length := longestQueryRun(pattern)
		if length >= 4 {
			out = append(out, runGram(c, uint8(bits.Len(uint(length))-1)))
			impliedTrigram = 3<<24 | uint32(c)*0x010101
			if length == len(pattern) {
				return out
			}
		}
	}
	tries := min(last+1, probes-len(out))
	for j := 0; j < tries; j++ {
		i := j * last / max(tries-1, 1)
		g := uint32(n) << 24
		for p := 0; p < n; p++ {
			g |= uint32(segmentFold(pattern[i+p])) << uint((n-1-p)*8)
		}
		if g == impliedTrigram {
			continue
		}
		seen := false
		for _, other := range out {
			if g == other {
				seen = true
				break
			}
		}
		if !seen {
			out = append(out, g)
		}
	}
	return out
}

// A posting is self-delimiting. The two low bits select singleton ordinal,
// bitmap, sparse gaps, or Rice gaps. Two single-byte codes mark a universal
// posting and a page-external posting.
const (
	postingSingle   = 0
	postingDense    = 1
	postingSparse   = 2
	postingRice     = 3
	postingAll      = 3
	postingExternal = 7
)

func appendPosting(dst []byte, ord []uint16, docs int) []byte {
	if len(ord) == docs {
		return append(dst, postingAll)
	}
	if len(ord) == 1 {
		return binary.AppendUvarint(dst, uint64(ord[0])<<2)
	}
	denseBytes := (docs + 7) / 8
	// A Golomb–Rice code represents a gap with its unary quotient and k low
	// bits. Compare its exact length with the bitmap and byte-varint alternatives.
	k := max(0, bits.Len(uint((int(ord[len(ord)-1])+1)/len(ord)))-1)
	prev, sparse, riceBits := -1, 0, len(ord)*(1+k)
	for _, o := range ord {
		gap := int(o) - prev - 1
		d := gap + 1
		if prev < 0 {
			d = gap
		}
		sparse += max(1, (bits.Len(uint(d))+6)/7)
		riceBits += gap >> k
		prev = int(o)
	}
	riceBytes := 1 + (riceBits+7)/8
	if riceBytes < min(denseBytes, sparse) {
		return appendRice(dst, ord, k, riceBits)
	}
	if denseBytes <= sparse {
		dst = binary.AppendUvarint(dst, uint64(denseBytes)<<2|postingDense)
		pos := len(dst)
		dst = append(dst, make([]byte, denseBytes)...)
		for _, v := range ord {
			dst[pos+int(v)/8] |= 1 << (v % 8)
		}
		return dst
	}
	dst = binary.AppendUvarint(dst, uint64(sparse)<<2|postingSparse)
	prev = 0
	for _, o := range ord {
		dst = binary.AppendUvarint(dst, uint64(int(o)-prev))
		prev = int(o)
	}
	return dst
}

func appendRice(dst []byte, ord []uint16, k, riceBits int) []byte {
	riceBytes := 1 + (riceBits+7)/8
	prev := -1
	dst = binary.AppendUvarint(dst, uint64(riceBytes)<<2|postingRice)
	dst = append(dst, byte(k)|byte((8-riceBits%8)%8)<<4)
	pos := len(dst)
	dst = append(dst, make([]byte, riceBytes-1+4)...)
	bit := 0
	mask := uint32(1<<k) - 1
	for _, o := range ord {
		gap := int(o) - prev - 1
		prev = int(o)
		bit += gap >> k
		index := pos + bit/8
		code := (uint32(gap)&mask)<<1 | 1
		binary.LittleEndian.PutUint32(dst[index:], uint32(dst[index])|code<<uint(bit%8))
		bit += k + 1
	}
	return dst[:len(dst)-4]
}

func postingLength(raw []byte) (int, error) {
	code, n := binary.Uvarint(raw)
	if n <= 0 {
		return 0, errSegment
	}
	if code&3 == postingSingle || code == postingAll || code == postingExternal {
		return n, nil
	}
	size := code >> 2
	if size == 0 || size > uint64(len(raw)-n) {
		return 0, errSegment
	}
	return n + int(size), nil
}
func postingBits(raw []byte, docs int, step func() error) ([]uint64, error) {
	if docs < 1 || docs > maxSegmentDocs {
		return nil, errSegment
	}
	length, err := postingLength(raw)
	if err != nil || length != len(raw) {
		return nil, errSegment
	}
	code, h := binary.Uvarint(raw)
	data := raw[h:]
	out := make([]uint64, (docs+63)/64)
	switch code & 3 {
	case postingSingle:
		o := code >> 2
		if o >= uint64(docs) {
			return nil, errSegment
		}
		out[o/64] |= 1 << (o % 64)
	case postingSparse:
		var ord uint64
		for i := 0; len(data) > 0; i++ {
			if i != 0 && i%256 == 0 && step != nil {
				if err := step(); err != nil {
					return nil, err
				}
			}
			gap, n := binary.Uvarint(data)
			if n <= 0 || gap >= uint64(docs)-ord || (i > 0 && gap == 0) {
				return nil, errSegment
			}
			ord += gap
			out[ord/64] |= 1 << (ord % 64)
			data = data[n:]
		}
	case postingDense:
		if len(data) != (docs+7)/8 {
			return nil, errSegment
		}
		for i := 0; len(data) > 0; i++ {
			if i != 0 && i%32 == 0 && step != nil {
				if err := step(); err != nil {
					return nil, err
				}
			}
			if len(data) >= 8 {
				out[i] = binary.LittleEndian.Uint64(data)
				data = data[8:]
				continue
			}
			for j, b := range data {
				out[i] |= uint64(b) << uint(j*8)
			}
			break
		}
		if docs%64 != 0 && out[len(out)-1]>>uint(docs%64) != 0 {
			return nil, errSegment
		}
	case postingRice:
		if code != postingAll {
			if code == postingExternal || len(data) < 2 {
				return nil, errSegment
			}
			return decodeRice(data, out, docs, step)
		}
		for i := range out {
			if i != 0 && i%32 == 0 && step != nil {
				if err := step(); err != nil {
					return nil, err
				}
			}
			out[i] = ^uint64(0)
		}
		if docs%64 != 0 {
			out[len(out)-1] = 1<<uint(docs%64) - 1
		}
	}
	return out, nil
}

// Load a zero-extended word at the final partial word of a posting.
func riceWord(src []byte) uint64 {
	if len(src) >= 8 {
		return binary.LittleEndian.Uint64(src)
	}
	var tail [8]byte
	copy(tail[:], src)
	return binary.LittleEndian.Uint64(tail[:])
}
func decodeRice(raw []byte, out []uint64, docs int, step func() error) ([]uint64, error) {
	k := int(raw[0] & 15)
	unused := int(raw[0] >> 4)
	data := raw[1:]
	nBits := len(data)*8 - unused
	if len(data) > (docs+7)/8 || unused > 7 || (unused > 0 && data[len(data)-1]>>uint(8-unused) != 0) {
		return nil, errSegment
	}
	if k == 0 {
		// A zero-parameter Rice stream is itself a bitmap ending at the last ordinal.
		if nBits > docs || data[(nBits-1)/8]&(1<<uint((nBits-1)%8)) == 0 {
			return nil, errSegment
		}
		for i := 0; len(data) > 0; i++ {
			if i != 0 && i%32 == 0 && step != nil {
				if err := step(); err != nil {
					return nil, err
				}
			}
			out[i] = riceWord(data)
			data = data[min(8, len(data)):]
		}
		return out, nil
	}
	ord := -1
	mask := uint64(1<<k) - 1
	pos := 0
	decoded := 0
	for pos < nBits {
		start := pos
		available := min(nBits-pos, 64-pos%8)
		w := riceWord(data[pos/8:]) >> uint(pos%8)
		for {
			zeros := bits.TrailingZeros64(w)
			used := zeros + 1 + k
			if used > available {
				break
			}
			delta := 1 + (zeros << k) + int((w>>uint(zeros+1))&mask)
			ord += delta
			if ord >= docs {
				return nil, errSegment
			}
			out[ord/64] |= 1 << uint(ord%64)
			pos += used
			available -= used
			w >>= uint(used)
			decoded++
			if decoded%256 == 0 && step != nil {
				if err := step(); err != nil {
					return nil, err
				}
			}
		}
		if pos != start {
			continue
		}
		// Only very long unary quotients and truncated inputs reach this path.
		w = riceWord(data[pos/8:]) >> uint(pos%8)
		for w == 0 {
			pos = min(nBits, pos+64-pos%8)
			if pos >= nBits {
				return nil, errSegment
			}
			w = riceWord(data[pos/8:])
		}
		pos += bits.TrailingZeros64(w) + 1
		quotient := pos - start - 1
		if pos+k > nBits || quotient > docs>>k {
			return nil, errSegment
		}
		low := riceWord(data[pos/8:]) >> uint(pos%8)
		ord += 1 + (quotient << k) + int(low&mask)
		if ord >= docs {
			return nil, errSegment
		}
		out[ord/64] |= 1 << uint(ord%64)
		pos += k
		decoded++
		if decoded%256 == 0 && step != nil {
			if err := step(); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}
