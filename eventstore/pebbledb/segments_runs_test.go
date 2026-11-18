package pebbledb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

func TestRunGramsStreamingAndByteAlphabet(t *testing.T) {
	for i := range 256 {
		c := byte(i)
		folded := segmentFold(c)
		separator := byte(0)
		if folded == 0 {
			separator = 1
		}
		body := bytes.Repeat([]byte{c}, 33)
		body = append(body, separator)
		body = append(body, bytes.Repeat([]byte{c}, 17)...)
		var window gramWindow
		var runs []uint32
		for j := range body {
			window.add(body[j:j+1], func(g uint32) {
				if g>>8 == runGram(folded, 0)>>8 {
					runs = append(runs, g)
				}
			})
		}
		require.Equal(t, []uint32{runGram(folded, 2), runGram(folded, 3), runGram(folded, 4), runGram(folded, 5)}, runs)
		for _, n := range []int{4, 7, 8, 9, 16, 31, 32} {
			query := string(bytes.Repeat([]byte{c}, n))
			g := queryGrams(query)
			require.Len(t, g, 1)
			require.Contains(t, runs, g[0])
		}
	}
	require.Equal(t, []uint32{runGram('a', 3)}, queryGrams("AaAaAaAaa"))
	require.NotContains(t, queryGrams("abcabc"), runGram('a', 2))
	mixed := queryGrams("abcd33333333efghiFFFFjkl")
	require.Contains(t, mixed, runGram('3', 3))
	require.NotContains(t, mixed, 3<<24|uint32('3')*0x010101)
	require.LessOrEqual(t, len(mixed), 8)
}

func TestRunPostingsFilterShorterRuns(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	var events []nostr.Event
	for i := range 96 {
		n := 3 + i%5
		if i >= 90 {
			n = 8 + i - 90
		}
		content := strings.Repeat("7", n) + "prefix" + strings.Repeat("A", n)
		ev := segmentFixtureEvent(i, int64(i), content)
		events = append(events, ev)
		require.NoError(t, s.SaveEvent(t.Context(), ev))
	}
	require.NoError(t, s.FlushIndex(t.Context()))
	before := s.Stats().EventsLoaded
	n, err := s.CountEvents(t.Context(), nostr.Filter{Search: "aAaAaAaAa"})
	require.NoError(t, err)
	require.EqualValues(t, 5, n)
	require.LessOrEqual(t, s.Stats().EventsLoaded-before, int64(6))
	for _, query := range []string{"777", "7777", "7777777", "77777777", "777777777", "77777777777777", "7777PREFIXaaaa"} {
		checkSegmentSearch(t, s, events, query, 0, 0, 5)
	}
	// Reclamation remaps both the run postings and the ordinary grams.
	for _, ev := range events[:30] {
		require.NoError(t, s.DeleteEvent(t.Context(), ev.ID))
	}
	require.NoError(t, s.FlushIndex(t.Context()))
	checkSegmentSearch(t, s, events[30:], "777777777", 0, 0, 3)
}

func TestRunPostingsAcrossStoredChunks(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	// Eight repeated bytes straddle a chunk boundary. Neither chunk alone meets it.
	content := strings.Repeat("xy", (largeChunkBytes-4)/2) + "QqQqQqQq" + strings.Repeat("yx", largeChunkBytes/2)
	large := segmentFixtureEvent(1, 3, content)
	other := segmentFixtureEvent(2, 2, "just qqqq")
	for _, ev := range []nostr.Event{large, other} {
		require.NoError(t, s.SaveEvent(t.Context(), ev))
	}
	for range 2 {
		checkSegmentSearch(t, s, []nostr.Event{large, other}, "qqqQQQQq", 0, 0, 10)
		require.NoError(t, s.FlushIndex(t.Context()))
	}
}

func TestRunPostingsRespectScanBudget(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.SegmentDocs = 1
	opts.MaxScanKeys = 5
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	ctx := t.Context()
	for i := range 24 {
		require.NoError(t, s.SaveEvent(ctx, segmentFixtureEvent(i, int64(i+1), "xxxx")))
	}
	newest := segmentFixtureEvent(25, 100, "xxxxxxxxx")
	require.NoError(t, s.SaveEvent(ctx, newest))
	require.NoError(t, s.FlushIndex(ctx))
	var hits []nostr.ID
	for ev, err := range s.QueryEvents(ctx, nostr.Filter{Search: "XXXXXXXXX", Limit: 1}, 1) {
		require.NoError(t, err)
		hits = append(hits, ev.ID)
	}
	require.Equal(t, []nostr.ID{newest.ID}, hits)
	// An exact count across many matching segments still consumes the same budget.
	_, err = s.CountEvents(ctx, nostr.Filter{Search: "xxxx"})
	require.ErrorIs(t, err, ErrScanBudgetExceeded)
}
