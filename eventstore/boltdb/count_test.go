package boltdb

import (
	"testing"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

// CountEventsHLL without EnableHLLCacheFor set used to call a nil func, and its uncached path
// never advanced the cursor after a match so it looped forever.
func TestCountEventsHLLWithoutCache(t *testing.T) {
	ctx := t.Context()
	b := &BoltBackend{Path: t.TempDir() + "/db"}
	require.NoError(t, b.Init(ctx))
	defer b.Close()

	targetID := nostr.Generate().Public().Hex()
	for range 3 {
		sk := nostr.Generate()
		evt := nostr.Event{Kind: 7, CreatedAt: nostr.Now(), Content: "+", Tags: nostr.Tags{{"e", targetID}}}
		require.NoError(t, evt.Sign(sk))
		require.NoError(t, b.SaveEvent(ctx, evt))
	}

	filter := nostr.Filter{Kinds: []nostr.Kind{7}, Tags: nostr.TagMap{"e": {targetID}}}
	count, sketch, err := b.CountEventsHLL(filter, 0)
	require.NoError(t, err)
	require.Equal(t, uint32(3), count)
	require.NotNil(t, sketch)
}
