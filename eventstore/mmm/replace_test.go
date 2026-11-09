package mmm

import (
	"fmt"
	"testing"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

// A replace that deletes several previous events in one transaction must remove all of their
// index entries; otherwise stale entries point at freed space that later events get written into.
func TestReplaceDeletingSeveralEvents(t *testing.T) {
	mmmm := &MultiMmapManager{Dir: t.TempDir()}
	require.NoError(t, mmmm.Init())
	defer mmmm.Close()

	il, err := mmmm.EnsureLayer("main")
	require.NoError(t, err)

	sk := nostr.Generate()
	pk := nostr.GetPublicKey(sk)

	for round := range 20 {
		base := nostr.Timestamp(1000 + round*100)

		// SaveEvent doesn't replace, so these coexist and the next ReplaceEvent has to delete all of them
		for i := range 3 {
			evt := nostr.Event{Kind: 0, CreatedAt: base + nostr.Timestamp(i), Content: fmt.Sprintf("old %d %d", round, i)}
			require.NoError(t, evt.Sign(sk))
			require.NoError(t, il.SaveEvent(evt))
		}

		latest := nostr.Event{Kind: 0, CreatedAt: base + 50, Content: fmt.Sprintf("new %d", round)}
		require.NoError(t, latest.Sign(sk))
		deleted, err := il.ReplaceEvent(latest)
		require.NoError(t, err)

		// the previous round's latest event plus this round's three
		expected := 4
		if round == 0 {
			expected = 3
		}
		require.Len(t, deleted, expected, "round %d: replace saw stale index entries", round)

		// CountEvents isn't capped by the theoretical limit of 1 for replaceables like QueryEvents is
		count, err := il.CountEvents(nostr.Filter{Authors: []nostr.PubKey{pk}, Kinds: []nostr.Kind{0}})
		require.NoError(t, err)
		require.Equal(t, uint32(1), count, "round %d: stale index entries survived the replace", round)
	}
}
