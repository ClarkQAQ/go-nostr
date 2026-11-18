package pebbledb

import (
	"bytes"
	"context"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

func TestContainsInlineLiteral(t *testing.T) {
	rng := rand.New(rand.NewPCG(481, 97))
	alphabet := []byte{'a', 'A', 'b', 'B', 'c', 'C', '!', 0, 0xff}
	generate := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[rng.IntN(len(alphabet))]
		}
		return string(b)
	}
	for _, size := range []int{0, 1, 2, 7, 31, 32, 33, 80} {
		for i := range 100 {
			text, pattern := generate(64+i), generate(size)
			if i%2 == 0 && size < len(text) {
				start := rng.IntN(len(text) - size + 1)
				pattern = text[start : start+size]
			}
			pattern = foldASCII(pattern)
			want := strings.Contains(foldASCII(text), pattern)
			require.Equal(t, want, containsInlineLiteral(text, pattern))
		}
	}
}

func openQueryTestStore(t *testing.T, budget int) *PebbleStore {
	t.Helper()
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.MaxScanKeys = budget
	db, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func TestQueryBudgetAndLimit(t *testing.T) {
	s := openQueryTestStore(t, 1)
	ctx := context.Background()
	for i := byte(1); i <= 3; i++ {
		ev := nostr.Event{ID: nostr.ID{i}, CreatedAt: 10, Kind: 1}
		require.NoError(t, s.SaveEvent(ctx, ev))
	}
	for _, f := range []nostr.Filter{{Limit: 1}, {Kinds: []nostr.Kind{1}, Limit: 1}} {
		before := s.Stats()
		var got []nostr.ID
		for ev, err := range s.QueryEvents(ctx, f, 0) {
			require.NoError(t, err)
			got = append(got, ev.ID)
		}
		require.Equal(t, []nostr.ID{{3}}, got)
		require.EqualValues(t, 1, s.Stats().KeysScanned-before.KeysScanned)
		require.EqualValues(t, 1, s.Stats().EventsLoaded-before.EventsLoaded)
	}
	var seen int
	for _, err := range s.QueryEvents(ctx, nostr.Filter{}, 0) {
		if seen == 1 {
			require.ErrorIs(t, err, ErrScanBudgetExceeded)
			return
		}
		require.NoError(t, err)
		seen++
	}
	t.Fatal("expected budget error after first event")
}

func TestQueryCountBoundaries(t *testing.T) {
	s := openQueryTestStore(t, 1000)
	ctx := context.Background()
	var events []nostr.Event
	for i, ts := range []nostr.Timestamp{1, 3599, 3600, 3601, 7200, 10801, 14401, 86399, 86400, 172900} {
		ev := nostr.Event{ID: nostr.ID{byte(i + 1)}, CreatedAt: ts, Kind: 1, Tags: nostr.Tags{{"topic", "x"}}}
		require.NoError(t, s.SaveEvent(ctx, ev))
		events = append(events, ev)
	}
	for _, f := range []nostr.Filter{
		{Kinds: []nostr.Kind{1, 1}, Since: 3601, Until: 14401},
		{Kinds: []nostr.Kind{1}, Since: 3599, Until: 86400},
		{Since: 3599}, {Until: 7200}, {Since: 86400, Until: 3599},
		{IDs: []nostr.ID{}}, {Authors: []nostr.PubKey{}}, {Kinds: []nostr.Kind{}},
		{Tags: nostr.TagMap{"x": {}}}, {Tags: nostr.TagMap{"topic": {"x"}}},
		{Kinds: []nostr.Kind{1}, Tags: nostr.TagMap{"topic": {"x"}}},
	} {
		var want []nostr.ID
		for i := len(events) - 1; i >= 0; i-- {
			if f.Matches(events[i]) {
				want = append(want, events[i].ID)
			}
		}
		var got []nostr.ID
		for ev, err := range s.QueryEvents(ctx, f, 1000) {
			require.NoError(t, err)
			got = append(got, ev.ID)
		}
		n, err := s.CountEvents(ctx, f)
		require.NoError(t, err)
		require.Equal(t, want, got, "filter %s", f)
		require.EqualValues(t, len(want), n, "filter %s", f)
	}
	f := nostr.Filter{IDs: []nostr.ID{events[0].ID, events[0].ID, events[1].ID}}
	before := s.Stats().EventsLoaded
	n, err := s.CountEvents(ctx, f)
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
	require.Equal(t, before, s.Stats().EventsLoaded)
}

func TestQuerySnapshotAcrossWrites(t *testing.T) {
	s := openQueryTestStore(t, 100)
	ctx := context.Background()
	var first, second = nostr.Event{ID: nostr.ID{1}, CreatedAt: 9}, nostr.Event{ID: nostr.ID{2}, CreatedAt: 10}
	require.NoError(t, s.SaveEvent(ctx, first))
	require.NoError(t, s.SaveEvent(ctx, second))
	var got []nostr.ID
	for ev, err := range s.QueryEvents(ctx, nostr.Filter{}, 100) {
		require.NoError(t, err)
		got = append(got, ev.ID)
		if len(got) == 1 {
			require.NoError(t, s.DeleteEvent(ctx, first.ID))
			first.ID = nostr.ID{3}
			require.NoError(t, s.SaveEvent(ctx, first))
		}
	}
	require.Equal(t, []nostr.ID{{2}, {1}}, got)
}

func TestScanPagesAndSnapshotClose(t *testing.T) {
	s := openQueryTestStore(t, 10)
	ctx := context.Background()
	for _, i := range []byte{9, 3, 7} {
		require.NoError(t, s.SaveEvent(ctx, nostr.Event{ID: nostr.ID{i}, CreatedAt: nostr.Timestamp(10 - i)}))
	}
	page, cursor, done, err := s.Scan(ctx, nostr.ID{}, 2)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, []nostr.ID{{3}, {7}}, []nostr.ID{page[0].ID, page[1].ID})
	require.Equal(t, nostr.ID{7}, cursor)
	require.NoError(t, s.DeleteEvent(ctx, cursor))
	page, _, done, err = s.Scan(ctx, cursor, 2)
	require.NoError(t, err)
	require.True(t, done)
	require.Len(t, page, 1)
	require.Equal(t, nostr.ID{9}, page[0].ID)
}

func TestStructuredDisjunctionsAndTies(t *testing.T) {
	s := openQueryTestStore(t, 100)
	ctx := context.Background()
	evs := []nostr.Event{
		{ID: nostr.ID{1}, PubKey: nostr.PubKey{5}, Kind: 1, CreatedAt: 11, Tags: nostr.Tags{{"p", "one"}, {"p", "two"}, {"topic", "alpha"}}},
		{ID: nostr.ID{2}, PubKey: nostr.PubKey{6}, Kind: 1, CreatedAt: 11, Tags: nostr.Tags{{"p", "two"}, {"topic", "alpha"}}},
		{ID: nostr.ID{3}, PubKey: nostr.PubKey{5}, Kind: 1, CreatedAt: 9, Tags: nostr.Tags{{"p", "three"}, {"topic", "beta"}}},
	}
	for _, ev := range evs {
		require.NoError(t, s.SaveEvent(ctx, ev))
	}
	for _, f := range []nostr.Filter{
		{Tags: nostr.TagMap{"p": {"one", "two", "one"}, "topic": {"alpha"}}},
		{Authors: []nostr.PubKey{{5}, {5}, {6}}, Kinds: []nostr.Kind{1, 1}, Tags: nostr.TagMap{"topic": {"alpha"}}},
		{IDs: []nostr.ID{{1}, {2}, {2}, {3}}, Since: 10},
		{IDs: []nostr.ID{{2}, {1}}, Kinds: []nostr.Kind{1}, Tags: nostr.TagMap{"p": {"one", "two"}}},
	} {
		var ids []nostr.ID
		for ev, err := range s.QueryEvents(ctx, f, 0) {
			require.NoError(t, err)
			ids = append(ids, ev.ID)
		}
		require.Equal(t, []nostr.ID{{2}, {1}}, ids)
		n, err := s.CountEvents(ctx, f)
		require.NoError(t, err)
		require.EqualValues(t, 2, n)
	}
}

func TestHLLMissingSketchCountsDistinct(t *testing.T) {
	s := openQueryTestStore(t, 100)
	ctx := context.Background()
	ref := nostr.ID{0xab}.Hex()
	for i := byte(0); i < 6; i++ {
		ev := nostr.Event{ID: nostr.ID{i + 1}, PubKey: nostr.PubKey{i % 2}, CreatedAt: 10, Kind: 1, Tags: nostr.Tags{{"q", ref}}}
		require.NoError(t, s.SaveEvent(ctx, ev))
	}
	f := nostr.Filter{Kinds: []nostr.Kind{1, 1111}, Tags: nostr.TagMap{"q": {ref}}}
	count, h, err := s.CountEventsHLL(ctx, f, 8)
	require.NoError(t, err)
	require.Nil(t, h)
	require.EqualValues(t, 2, count)
	ev := nostr.Event{ID: nostr.ID{7}, PubKey: nostr.PubKey{3}, Kind: 1111, Tags: nostr.Tags{{"q", ref}}}
	require.NoError(t, s.SaveEvent(ctx, ev))
	_, h, err = s.CountEventsHLL(ctx, f, 8)
	require.NoError(t, err)
	require.NotNil(t, h)
	f.Tags["q"] = []string{strings.ToUpper(ref)}
	count, h, err = s.CountEventsHLL(ctx, f, 8)
	require.NoError(t, err)
	require.Nil(t, h)
	require.Zero(t, count)
}

func TestQueryAgainstReference(t *testing.T) {
	s := openQueryTestStore(t, 10000)
	s.maintenance <- struct{}{}
	holding := true
	defer func() {
		if holding {
			<-s.maintenance
		}
	}()
	ctx := context.Background()
	r := rand.New(rand.NewPCG(13, 29))
	events := make([]nostr.Event, 0, 80)
	texts := []string{"a", "ab\x00b", "TeST 卡片", "你好，World！", "foo test bar", "s tr", "", "xyz", "ÄBC", string([]byte{255, 'X', 0})}
	times := []nostr.Timestamp{0, 1, 3600, 7200, 7199, 86399, 86400, 86401, 1700000000, math.MaxInt64 - 1, math.MaxInt64}
	for i := range 80 {
		ev := nostr.Event{ID: nostr.ID{byte(i + 1)}, PubKey: nostr.PubKey{byte(r.IntN(4))}, Kind: nostr.Kind(r.IntN(3)),
			CreatedAt: times[r.IntN(len(times))], Content: texts[r.IntN(len(texts))]}
		if r.IntN(2) == 0 {
			ev.Tags = append(ev.Tags, nostr.Tag{"p", "one"})
		}
		if r.IntN(2) == 0 {
			ev.Tags = append(ev.Tags, nostr.Tag{"p", "two"})
		}
		if r.IntN(2) == 0 {
			ev.Tags = append(ev.Tags, nostr.Tag{"topic", "other"})
		}
		require.NoError(t, s.SaveEvent(ctx, ev))
		events = append(events, ev)
	}
	slices.SortFunc(events, func(a, b nostr.Event) int {
		if a.CreatedAt > b.CreatedAt {
			return -1
		}
		if a.CreatedAt < b.CreatedAt {
			return 1
		}
		return bytes.Compare(b.ID[:], a.ID[:])
	})
	patterns := []string{"", "a", "X", "ab", "st", "TesT", "卡", "你好", "\x00", "Ä", "ä", "d!", "xyz", "not-present", string([]byte{255, 'x'})}
	refFold := func(s string) string {
		out := []byte(s)
		for i, v := range out {
			if v >= 'A' && v <= 'Z' {
				out[i] = v + 32
			}
		}
		return string(out)
	}
	var filters []nostr.Filter
	for _, p := range patterns {
		filters = append(filters, nostr.Filter{Search: p})
	}
	for range 128 {
		f := nostr.Filter{Search: patterns[r.IntN(len(patterns))], Limit: r.IntN(6)}
		if r.IntN(3) == 0 {
			f.Authors = []nostr.PubKey{{byte(r.IntN(4))}, {byte(r.IntN(4))}}
		}
		if r.IntN(3) == 0 {
			f.Kinds = []nostr.Kind{nostr.Kind(r.IntN(3)), nostr.Kind(r.IntN(3))}
		}
		if r.IntN(5) == 0 {
			f.IDs = []nostr.ID{{byte(r.IntN(80) + 1)}, {byte(r.IntN(80) + 1)}}
		}
		if r.IntN(3) == 0 {
			f.Tags = nostr.TagMap{"p": {"one", "two", "one"}}
		}
		if r.IntN(3) == 0 {
			if f.Tags == nil {
				f.Tags = make(nostr.TagMap)
			}
			f.Tags["topic"] = []string{"other"}
		}
		if r.IntN(3) == 0 {
			f.Since = times[r.IntN(len(times))]
		}
		if r.IntN(3) == 0 {
			f.Until = times[r.IntN(len(times))]
		}
		filters = append(filters, f)
	}
	for pass := range 2 {
		if pass > 0 {
			<-s.maintenance
			holding = false
			require.NoError(t, s.FlushIndex(ctx))
		}
		for _, f := range filters {
			var want []nostr.ID
			for _, ev := range events {
				if f.Matches(ev) && strings.Contains(refFold(ev.Content), refFold(f.Search)) {
					want = append(want, ev.ID)
				}
			}
			n, err := s.CountEvents(ctx, f)
			require.NoError(t, err)
			require.EqualValues(t, len(want), n, "pass %d filter %s", pass, f)
			var got []nostr.ID
			for ev, err := range s.QueryEvents(ctx, f, 1000) {
				require.NoError(t, err)
				got = append(got, ev.ID)
			}
			if f.Limit > 0 && len(want) > f.Limit {
				want = want[:f.Limit]
			}
			require.Equal(t, want, got, "pass %d filter %s", pass, f)
		}
	}
}

func TestReuseQuerySequenceAndClose(t *testing.T) {
	s := openQueryTestStore(t, 100)
	ctx := context.Background()
	require.NoError(t, s.SaveEvent(ctx, nostr.Event{ID: nostr.ID{1}}))
	seq := s.QueryEvents(ctx, nostr.Filter{}, 0)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for ev, err := range seq {
				if err != nil || ev.ID != (nostr.ID{1}) {
					t.Errorf("unexpected result %v, %v", ev.ID, err)
				}
			}
		})
	}
	wg.Wait()
	closed := make(chan error, 1)
	for _, err := range seq {
		require.NoError(t, err)
		go func() { closed <- s.Close() }()
		<-s.done
		break
	}
	require.NoError(t, <-closed)
	for _, err := range seq {
		require.ErrorIs(t, err, ErrClosed)
	}
}

func TestQueryCancelAndFanoutBudget(t *testing.T) {
	s := openQueryTestStore(t, 1)
	ctx := context.Background()
	f := nostr.Filter{Authors: []nostr.PubKey{{1}, {2}, {3}}}
	var queryErr error
	for _, err := range s.QueryEvents(ctx, f, 0) {
		queryErr = err
	}
	require.ErrorIs(t, queryErr, ErrScanBudgetExceeded)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	n, err := s.CountEvents(cancelled, nostr.Filter{IDs: []nostr.ID{}})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, n)
}

func TestWideIndexFrontier(t *testing.T) {
	ctx := t.Context()
	s := openQueryTestStore(t, 10000)
	const authors = maxIndexIterators + 10
	var all []nostr.Event
	var pks []nostr.PubKey
	var tags []string
	for i := range authors {
		pk := nostr.PubKey{byte(i)}
		pks = append(pks, pk)
		value := strconv.Itoa(i)
		tags = append(tags, value)
		for j := range 2 {
			ev := nostr.Event{
				ID: nostr.ID{byte(i), byte(j + 1)}, PubKey: pk,
				CreatedAt: nostr.Timestamp((i + j) % 4),
				Tags:      nostr.Tags{{"t", value}, {"t", strconv.Itoa((i + 1) % authors)}},
			}
			require.NoError(t, s.SaveEvent(ctx, ev))
			all = append(all, ev)
		}
	}
	// Pin results in an SST so open table iterators expose a regression
	// to keeping one Pebble iterator alive for each selected prefix.
	require.NoError(t, s.db.Flush())
	slices.SortFunc(all, func(a, b nostr.Event) int {
		if a.CreatedAt != b.CreatedAt {
			return int(b.CreatedAt - a.CreatedAt)
		}
		return bytes.Compare(b.ID[:], a.ID[:])
	})
	for _, f := range []nostr.Filter{
		{Authors: pks, Since: 1, Until: 2},
		{Tags: nostr.TagMap{"t": tags}, Since: 1, Until: 2},
	} {
		var want, got []nostr.ID
		for _, ev := range all {
			if f.Matches(ev) {
				want = append(want, ev.ID)
			}
		}
		count, err := s.CountEvents(ctx, f)
		require.NoError(t, err)
		require.EqualValues(t, len(want), count)
		var removed nostr.Event
		for ev, err := range s.QueryEvents(ctx, f, 1000) {
			require.NoError(t, err)
			got = append(got, ev.ID)
			if len(got) == 1 {
				require.Less(t, s.db.Metrics().TableIters, int64(16))
				for _, candidate := range all {
					if candidate.ID == want[1] {
						removed = candidate
						break
					}
				}
				require.NoError(t, s.DeleteEvent(ctx, removed.ID))
			}
		}
		require.Equal(t, want, got)
		require.NoError(t, s.SaveEvent(ctx, removed))
	}
}

func TestSearchFanoutResume(t *testing.T) {
	ctx := t.Context()
	opts := DefaultOptions(t.TempDir())
	opts.SegmentDocs = 1
	opts.SyncMode = SyncModeNone
	s, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	const busy = maxActiveSearchSegments + 5
	for i := range busy + 1 {
		ts := nostr.Timestamp(10)
		if i == busy {
			ts++
		}
		ev := nostr.Event{ID: nostr.ID{byte(i + 1)}, CreatedAt: ts, Content: "x"}
		require.NoError(t, s.SaveEvent(ctx, ev))
	}
	require.NoError(t, s.FlushIndex(ctx))
	// One strictly newer hit is delivered before same-second segments
	// exceed the frontier cap. Charge the probe budget through the resume.
	snap, release, err := s.readSnapshot(ctx)
	require.NoError(t, err)
	func() {
		defer release()
		var steps, seen int64
		err := s.searchCandidates(ctx, snap, "x", 0, math.MaxInt64,
			func() error {
				steps++
				return nil
			},
			func(ref searchRef) bool {
				seen++
				return true
			})
		require.ErrorIs(t, err, errSearchFanout)
		require.EqualValues(t, 1, seen)
		q := newQuery(s, snap, ctx, nostr.Filter{Search: "x"})
		q.scanned = int64(opts.MaxScanKeys) - steps - 2
		seen = 0
		err = q.walk(true, func(nostr.Event) bool {
			seen++
			return true
		})
		require.ErrorIs(t, err, ErrScanBudgetExceeded)
		require.EqualValues(t, 3, seen)
	}()
	f := nostr.Filter{Search: "X", Until: 11}
	count, err := s.CountEvents(ctx, f)
	require.NoError(t, err)
	require.EqualValues(t, busy+1, count)
	var got []nostr.ID
	for ev, err := range s.QueryEvents(ctx, f, 1000) {
		require.NoError(t, err)
		got = append(got, ev.ID)
		if len(got) == 1 {
			require.NoError(t, s.DeleteEvent(ctx, nostr.ID{1}))
			require.NoError(t, s.SaveEvent(ctx, nostr.Event{ID: nostr.ID{250}, CreatedAt: 10, Content: "x"}))
		}
	}
	var want []nostr.ID
	for i := busy + 1; i > 0; i-- {
		want = append(want, nostr.ID{byte(i)})
	}
	require.Equal(t, want, got)
}
