package pebbledb

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

// Keep maintenance under the test's control so each explicitly sealed group
// remains a separate segment until the test requests a merge.
func openGramPageStore(t *testing.T) *PebbleStore {
	t.Helper()
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.maintenance <- struct{}{}
	t.Cleanup(func() { <-s.maintenance })
	return s
}

func TestGramPageSuffixLookupAndIntersection(t *testing.T) {
	s := openGramPageStore(t)
	ctx := t.Context()
	var events []nostr.Event
	seal := func() {
		t.Helper()
		ok, err := s.buildSegment(ctx)
		require.NoError(t, err)
		require.True(t, ok)
	}
	save := func(content string) {
		t.Helper()
		ev := segmentFixtureEvent(len(events), int64(len(events)+1), content)
		require.NoError(t, s.SaveEvent(ctx, ev))
		events = append(events, ev)
	}
	for _, text := range []string{"ababb", "aba/bab/abb", "ababa", "abb"} {
		save(text)
	}
	seal()
	for suffix := range 256 {
		save(string([]byte{'x', 'y', byte(suffix)}))
	}
	seal()
	// This newest segment has the "ab" page but neither "aba" nor "abb".
	// Searching it must continue to the older segments.
	save("abx")
	seal()

	for _, query := range []string{"aba", "abb", "ababb", "ababa", "aba/bab", "abz", "XY"} {
		checkSegmentSearch(t, s, events, query, 0, 0, 0)
	}
	for suffix := range 256 {
		checkSegmentSearch(t, s, events, string([]byte{'x', 'y', byte(suffix)}), 0, 0, 0)
	}
	snap := s.db.NewSnapshot()
	defer snap.Close()
	var candidates []nostr.ID
	err := s.searchCandidates(ctx, snap, "ababb", 0, 300, func() error { return nil }, func(ref searchRef) bool {
		candidates = append(candidates, ref.id)
		return true
	})
	require.NoError(t, err)
	// "aba/bab/abb" reaches the body check. "ababa" lacks the "abb" suffix.
	require.Equal(t, []nostr.ID{events[1].ID, events[0].ID}, candidates)
}

func TestGramPageSpillRetirementAndSnapshot(t *testing.T) {
	s := openGramPageStore(t)
	ctx := t.Context()
	rng := rand.New(rand.NewPCG(73, 9))
	const count = 320
	events := make([]nostr.Event, 0, count)
	for i := range count {
		var content []byte
		for suffix := range 256 {
			if suffix >= 'A' && suffix <= 'Z' || rng.IntN(2) == 0 {
				continue
			}
			content = append(content, 'w', 'x', byte(suffix), '|')
		}
		ev := segmentFixtureEvent(i, int64(i+1), string(content))
		require.NoError(t, s.SaveEvent(ctx, ev))
		events = append(events, ev)
	}
	ok, err := s.buildSegment(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	snap := s.db.NewSnapshot()
	defer snap.Close()
	// "wx" carries hundreds of distinct, dense suffix postings in this segment.
	page := queryGrams("wxa")[0] >> 8
	prefix := binary.BigEndian.AppendUint32(segKey('P', 1), page)
	it, err := segPrefixIter(ctx, snap, prefix)
	require.NoError(t, err)
	require.True(t, it.First(), "expected an external posting for the wx page")
	externalKey := bytes.Clone(it.Key())
	require.NoError(t, it.Close())

	const query = "wx\xff"
	checkSegmentSearch(t, s, events, query, 0, 0, 0)
	var want []nostr.ID
	for i := len(events) - 1; i >= 0; i-- {
		if strings.Contains(events[i].Content, query) {
			want = append(want, events[i].ID)
		}
	}
	var got []nostr.ID
	for ev, err := range s.QueryEvents(ctx, nostr.Filter{Search: query}, count) {
		require.NoError(t, err)
		if len(got) == 0 {
			for _, old := range events[:count/4] {
				require.NoError(t, s.DeleteEvent(ctx, old.ID))
			}
			merged, err := s.mergeSegments(ctx)
			require.NoError(t, err)
			require.True(t, merged)
		}
		got = append(got, ev.ID)
	}
	require.Equal(t, want, got)
	old, err := segmentGet(snap, externalKey)
	require.NoError(t, err)
	require.NotEmpty(t, old)
	current, err := segmentGet(s.db, externalKey)
	require.NoError(t, err)
	require.Nil(t, current)
	for _, q := range []string{"wx\x00", "wxz", query} {
		checkSegmentSearch(t, s, events[count/4:], q, 0, 0, 0)
	}
}
