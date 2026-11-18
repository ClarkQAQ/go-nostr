package pebbledb

import (
	"context"
	"encoding/binary"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

func TestSegmentPostingRepresentations(t *testing.T) {
	for _, tc := range []struct {
		ord  []uint16
		n    int
		kind byte
	}{
		{[]uint16{0, 130, 4000}, 4096, postingSparse},
		{[]uint16{0, 1, 2, 4, 5, 8}, 13, postingDense},
		{[]uint16{63, 64, 65, 66, 67, 68, 69, 70, 71, 72}, 73, postingRice},
	} {
		encoded := appendPosting(nil, tc.ord, tc.n)
		require.Equal(t, tc.kind, encoded[0]&3)
		mask, err := postingBits(encoded, tc.n, nil)
		require.NoError(t, err)
		var got []uint16
		for i, w := range mask {
			for w != 0 {
				got = append(got, uint16(i*64+bits.TrailingZeros64(w)))
				w &= w - 1
			}
		}
		require.Equal(t, tc.ord, got)
	}
	for _, invalid := range [][]byte{{}, {1, 0}, {1, 3, 255}, {0, 5, 0, 0}, {0, 5, 5}} {
		_, err := postingBits(invalid, 7, nil)
		require.ErrorIs(t, err, errSegment)
	}
}
func TestSegmentPostingBudget(t *testing.T) {
	ords := make([]uint16, 32768)
	for i := range ords {
		ords[i] = uint16(i * 2)
	}
	encoded := appendPosting(nil, ords, 65535)
	_, err := postingBits(encoded, 65535, func() error { return ErrScanBudgetExceeded })
	require.ErrorIs(t, err, ErrScanBudgetExceeded)
	var gaps []byte
	var ord []uint16
	for i := 0; i < 300; i++ {
		ord = append(ord, uint16(9*i))
		gap := uint64(9)
		if i == 0 {
			gap = 0
		}
		gaps = binary.AppendUvarint(gaps, gap)
	}
	sparse := binary.AppendUvarint(nil, uint64(len(gaps))<<2|postingSparse)
	sparse = append(sparse, gaps...)
	rice := appendPosting(nil, ord, 65535)
	require.Equal(t, byte(postingRice), rice[0]&3)
	for _, raw := range [][]byte{sparse, rice} {
		_, err := postingBits(raw, 65535, func() error { return ErrScanBudgetExceeded })
		require.ErrorIs(t, err, ErrScanBudgetExceeded)
	}

}

func TestSegmentMonth(t *testing.T) {
	for _, year := range []int{1970, 2000, 2024, 2400, 9999} {
		for month := time.January; month <= time.December; month++ {
			first := time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
			next := first.AddDate(0, 1, 0)
			m := searchMonth(uint64(first.Unix()))
			require.Equal(t, uint64(year*12+int(month)-1), m)
			require.Equal(t, m, searchMonth(uint64(next.Unix()-1)))
			require.Equal(t, uint64(next.Unix()), nextSearchMonth(uint64(first.Unix())))
			require.Equal(t, uint64(next.Unix()), nextSearchMonth(uint64(next.Unix()-1)))
		}
	}
	require.Greater(t, searchMonth(math.MaxInt64), searchMonth(1<<62))
}

func segmentFixtureEvent(i int, ts int64, text string) nostr.Event {
	var id nostr.ID
	binary.BigEndian.PutUint64(id[:], uint64(i+1))
	return nostr.Event{ID: id, CreatedAt: nostr.Timestamp(ts), Kind: 1, Content: text}
}
func checkSegmentSearch(t *testing.T, s *PebbleStore, events []nostr.Event, query string, lo, hi nostr.Timestamp, limit int) {
	t.Helper()
	f := nostr.Filter{Search: query, Since: lo, Until: hi, Limit: limit}
	var want []nostr.Event
	for _, ev := range events {
		if f.Matches(ev) && strings.Contains(foldASCII(ev.Content), foldASCII(query)) {
			want = append(want, ev)
		}
	}
	slices.SortFunc(want, func(a, b nostr.Event) int {
		if newerRef(searchRef{ts: uint64(a.CreatedAt), id: a.ID}, searchRef{ts: uint64(b.CreatedAt), id: b.ID}) {
			return -1
		}
		return 1
	})
	cnt, err := s.CountEvents(context.Background(), f)
	require.NoError(t, err)
	require.EqualValues(t, len(want), cnt, "query %q", query)
	if limit > 0 && len(want) > limit {
		want = want[:limit]
	}
	var got []nostr.ID
	for ev, err := range s.QueryEvents(context.Background(), f, 10000) {
		require.NoError(t, err)
		got = append(got, ev.ID)
	}
	require.Len(t, got, len(want), "query %q", query)
	for i, ev := range want {
		require.Equal(t, ev.ID, got[i], "query %q at %d", query, i)
	}
}

func TestSegmentDeltaMergeAndRecovery(t *testing.T) {
	ctx := context.Background()
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.SegmentDocs = 7
	opts.SegmentBytes = 256
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	// Freeze indexing to exercise mixed historical segments and the current delta.
	s.maintenance <- struct{}{}
	held := true
	defer func() {
		if held {
			<-s.maintenance
		}
	}()
	docs := make([]nostr.Event, 0, 105)
	samples := []string{"Abc-DEF 中文 世界", "xx\x00d ÉKİ", "aaaa 0123456789 ABC", "abc---def", "UTF8 🐈 END", "XyZ", "a", "no match", strings.Repeat("A", 75) + "TAIL"}
	rand := rand.New(rand.NewPCG(41, 22))
	for i := 0; i < 100; i++ {
		ts := int64(rand.IntN(3)*30*86400 + rand.IntN(8))
		docs = append(docs, segmentFixtureEvent(i, ts, samples[rand.IntN(len(samples))]))
		require.NoError(t, s.SaveEvent(ctx, docs[i]))
		if i%7 == 0 && i < 64 {
			_, err = s.buildSegment(ctx)
			require.NoError(t, err)
		}
	}
	checkAll := func() {
		for _, q := range []string{"a", "xy", "世界", "中", "🐈", "abc", "ABC-DEF", "---", "\x00d", "İ", "K", "不存在", "aaaaaaaaaaaaTAIL"} {
			checkSegmentSearch(t, s, docs, q, 0, 0, 0)
			checkSegmentSearch(t, s, docs, q, 2, 3*30*86400, 4)
		}
	}
	checkAll()
	<-s.maintenance
	held = false
	require.NoError(t, s.FlushIndex(ctx))
	checkAll()
	// Reuse the exact ID and timestamp with different content. The old
	// revision remains in its posting until the segment is reclaimed.
	for i := 0; i < len(docs); i += 3 {
		require.NoError(t, s.DeleteEvent(ctx, docs[i].ID))
		docs[i].Content = "replaced same coords"
		require.NoError(t, s.SaveEvent(ctx, docs[i]))
	}
	checkAll()
	require.NoError(t, s.FlushIndex(ctx))
	require.Zero(t, s.Stats().PendingDocs)
	require.NoError(t, s.Close())
	s, err = Open(opts)
	require.NoError(t, err)
	checkAll()
	checkSegmentSearch(t, s, docs, "REPLACED", 0, 0, 0)
}

func TestSegmentBoundedNewestFirst(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.SegmentDocs = 1
	opts.MaxScanKeys = 5
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	ctx := context.Background()
	for i := 0; i < 60; i++ {
		require.NoError(t, s.SaveEvent(ctx, segmentFixtureEvent(i, int64(100+i), "popular")))
	}
	require.NoError(t, s.FlushIndex(ctx))
	for _, q := range []string{"p", "op", "lar"} {
		var got []nostr.ID
		for ev, err := range s.QueryEvents(ctx, nostr.Filter{Search: q, Limit: 1}, 1) {
			require.NoError(t, err)
			got = append(got, ev.ID)
		}
		require.Equal(t, []nostr.ID{segmentFixtureEvent(59, 0, "").ID}, got)
	}
}

func TestSegmentMonthRotation(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SegmentDocs = 1
	opts.SyncMode = SyncModeNone
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	ctx := t.Context()
	s.maintenance <- struct{}{}
	defer func() { <-s.maintenance }()
	feb := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC).Unix()
	jan := feb - 86400
	for i, ts := range []int64{jan, jan + 1, feb} {
		require.NoError(t, s.SaveEvent(ctx, segmentFixtureEvent(i, ts, "late")))
	}
	for i := 0; i < 2; i++ {
		did, err := s.buildSegment(ctx)
		require.NoError(t, err)
		require.True(t, did)
	}
	it, err := segPrefixIter(ctx, s.db, []byte{'D'})
	require.NoError(t, err)
	defer it.Close()
	require.True(t, it.First())
	require.Equal(t, uint64(jan+1), readRef(it.Key()[1:]).ts)
	require.False(t, it.Next())
	require.NoError(t, it.Error())
}

func TestSegmentRetirementPreservesOlderSnapshot(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	ctx := t.Context()
	s.maintenance <- struct{}{}
	defer func() { <-s.maintenance }()
	var evs []nostr.Event
	for i := 0; i < 8; i++ {
		ev := segmentFixtureEvent(i, int64(i+1), "sealed")
		require.NoError(t, s.SaveEvent(ctx, ev))
		evs = append(evs, ev)
	}
	did, err := s.buildSegment(ctx)
	require.NoError(t, err)
	require.True(t, did)
	before := s.db.NewSnapshot()
	defer before.Close()
	require.NoError(t, s.DeleteEvent(ctx, evs[0].ID))
	did, err = s.mergeSegments(ctx)
	require.NoError(t, err)
	require.False(t, did)
	require.NoError(t, s.DeleteEvent(ctx, evs[1].ID))
	did, err = s.mergeSegments(ctx)
	require.NoError(t, err)
	require.True(t, did)
	for _, k := range [][]byte{segKey('s', 1), segKey('A', 1), segmentPage(1, 0), gramKey(queryGrams("sea")[0]>>8, 8, 1)} {
		raw, err := segmentGet(s.db, k)
		require.NoError(t, err)
		require.Nil(t, raw)
		raw, err = segmentGet(before, k)
		require.NoError(t, err)
		require.NotEmpty(t, raw)
	}
	var old []nostr.ID
	err = s.searchCandidates(ctx, before, "sealed", 0, math.MaxInt64, func() error { return nil }, func(ref searchRef) bool { old = append(old, ref.id); return true })
	require.NoError(t, err)
	require.Len(t, old, len(evs))
	checkSegmentSearch(t, s, evs[2:], "sealed", 0, 0, 0)
}

func TestGramPageSlotPacking(t *testing.T) {
	s := openQueryTestStore(t, 1000)
	batch := s.db.NewIndexedBatch()
	defer batch.Close()
	for _, tc := range []struct{ n, unique int }{{1, 1}, {2, 2}, {5, 3}, {16, 7}, {17, 16}, {32, 17}, {33, 3}, {129, 2}, {255, 1}, {256, 256}} {
		const prefix uint32 = 0x37879
		m := segmentMeta{id: uint64(tc.n), month: 24200, maxTS: 10, docs: 300}
		grams := make([]uint32, tc.n)
		terms := make(map[uint32][]uint16, tc.n)
		// Spread sparse suffixes throughout the byte range, including 0xff.
		for i := range grams {
			suffix := byte((i+1)*256/tc.n - 1)
			grams[i] = prefix<<8 | uint32(suffix)
			terms[grams[i]] = []uint16{uint16(i % tc.unique)}
		}
		var w gramPageWriter
		var suffixes []byte
		var lists [][]uint16
		for _, g := range grams {
			suffixes = append(suffixes, byte(g))
			lists = append(lists, terms[g])
		}
		require.NoError(t, w.write(batch, m, prefix, suffixes, lists))
		raw, err := segmentGet(batch, gramKey(prefix, m.maxTS, m.id))
		require.NoError(t, err)
		page, err := openGramPage(raw)
		require.NoError(t, err)
		require.Equal(t, tc.unique, page.lists)
		for i := range 256 {
			slot, ok := page.slot(byte(i))
			want, exists := terms[prefix<<8|uint32(i)]
			require.Equal(t, exists, ok, "suffix %d in %d", i, tc.n)
			if exists {
				list, err := page.posting(slot)
				require.NoError(t, err)
				require.Equal(t, appendPosting(nil, want, m.docs), list)
			}
		}
	}
}

func TestSegmentAbsentUnigramSkipsHistory(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.SegmentDocs = 1
	opts.MaxScanKeys = 1
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	ctx := t.Context()
	for i := range 40 {
		require.NoError(t, s.SaveEvent(ctx, segmentFixtureEvent(i, int64(i+1), "many common letters")))
	}
	require.NoError(t, s.FlushIndex(ctx))
	before := s.Stats()
	n, err := s.CountEvents(ctx, nostr.Filter{Search: "z"})
	require.NoError(t, err)
	require.Zero(t, n)
	for _, err := range s.QueryEvents(ctx, nostr.Filter{Search: "z"}, 1) {
		require.NoError(t, err)
		t.Fatal("unexpected unigram match")
	}
	after := s.Stats()
	require.Equal(t, before.KeysScanned, after.KeysScanned)
	require.Equal(t, before.EventsLoaded, after.EventsLoaded)
}

func TestSegmentStreamingGramsAcrossBoundaries(t *testing.T) {
	data := []byte("K\x00中AaA🔥z")
	var want []uint32
	for end := 1; end <= len(data); end++ {
		for n := 1; n <= min(end, 3); n++ {
			g := uint32(n) << 24
			for j, v := range data[end-n : end] {
				g |= uint32(segmentFold(v)) << uint(8*(n-1-j))
			}
			want = append(want, g)
		}
	}
	for split := 0; split <= len(data); split++ {
		var actual []uint32
		var window gramWindow
		visit := func(g uint32) { actual = append(actual, g) }
		window.add(data[:split], visit)
		window.add(nil, visit)
		window.add(data[split:], visit)
		require.Equal(t, want, actual)
	}
}

func TestSegmentCompactKeyOrder(t *testing.T) {
	values := []uint64{0, 1, 127, 128, 255, 256, 65535, 65536, 1<<32 - 1, 1 << 32, math.MaxInt64, math.MaxUint64}
	var prev []byte
	for _, ts := range values {
		for _, id := range values[1:] {
			k := gramKey(0x300ab, ts, id)
			require.Greater(t, slices.Compare(k, prev), 0)
			actualTS, actualID, err := gramPosition(k[4:])
			require.NoError(t, err)
			require.Equal(t, ts, actualTS)
			require.Equal(t, id, actualID)
			prev = k
		}
	}
	for _, bad := range [][]byte{{}, {0, 0}, {1, 0, 1, 0}, {2, 0, 1, 1, 1}, {1, 0, 1, 1, 42}} {
		_, _, err := gramPosition(bad)
		require.ErrorIs(t, err, errSegment)
	}
}

func TestSegmentExternalListAndCheckpoint(t *testing.T) {
	s := openQueryTestStore(t, 1000)
	batch := s.db.NewIndexedBatch()
	defer batch.Close()
	m := segmentMeta{id: 131, docs: 24000, maxTS: 256}
	const prefix = 0x37172
	var suffixes []byte
	var lists [][]uint16
	for i := range 36 {
		suffixes = append(suffixes, byte(i*2))
		list := []uint16{uint16(i)}
		if i == 16 || i == 31 {
			list = nil
			for j := i; j < m.docs; j += 2 {
				list = append(list, uint16(j))
			}
		}
		lists = append(lists, list)
	}
	var writer gramPageWriter
	require.NoError(t, writer.write(batch, m, prefix, suffixes, lists))
	raw, err := segmentGet(batch, gramKey(prefix, m.maxTS, m.id))
	require.NoError(t, err)
	p, err := openGramPage(raw)
	require.NoError(t, err)
	for i, suffix := range suffixes {
		slot, ok := p.slot(suffix)
		require.True(t, ok)
		list, err := p.posting(slot)
		require.NoError(t, err)
		if i == 16 || i == 31 {
			require.Nil(t, list)
			list, err = segmentGet(batch, overflowPostingKey(m.id, prefix, byte(slot)))
			require.NoError(t, err)
		}
		require.Equal(t, appendPosting(nil, lists[i], m.docs), list)
	}
	binary.LittleEndian.PutUint16(p.checkpoints, 0xffff)
	_, err = p.posting(16)
	require.ErrorIs(t, err, errSegment)
}

func TestSegmentRiceRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(593, 71))
	for _, n := range []int{15, 127, 1024, 8193, 65535} {
		for _, spacing := range []int{1, 2, 3, 5, 9, 17, 65, 257, 2048} {
			var ord []uint16
			want := make([]uint64, (n+63)/64)
			for i := r.IntN(spacing); i < n; i += 1 + r.IntN(spacing) {
				ord = append(ord, uint16(i))
				want[i/64] |= 1 << uint(i%64)
			}
			if len(ord) == 0 {
				continue
			}
			raw := appendPosting(nil, ord, n)
			got, err := postingBits(raw, n, nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	}
	// Invalid padding, a missing unary terminator, or a remainder truncated at the end.
	for _, raw := range [][]byte{{11, 0x80, 1}, {11, 0x70, 0x81}, {11, 0x70, 0}, {11, 0x71, 1}} {
		_, err := postingBits(raw, 64, nil)
		require.ErrorIs(t, err, errSegment)
	}
}
