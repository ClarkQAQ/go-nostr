package boltdb

import (
	"fmt"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

// CountEventsHLL without EnableHLLCacheFor set used to call a nil func, and its uncached path
// never advanced the cursor after a match so it looped forever.
func TestCountEventsHLLWithoutCache(t *testing.T) {
	b := &BoltBackend{Path: t.TempDir() + "/db"}
	require.NoError(t, b.Init())
	defer b.Close()

	target := nostr.Generate()
	targetId := nostr.GetPublicKey(target).Hex() // any 64-char hex works as an e tag value
	for range 3 {
		sk := nostr.Generate()
		evt := nostr.Event{Kind: 7, CreatedAt: nostr.Now(), Content: "+", Tags: nostr.Tags{{"e", targetId}}}
		require.NoError(t, evt.Sign(sk))
		require.NoError(t, b.SaveEvent(evt))
	}

	type result struct {
		count uint32
		err   error
	}
	done := make(chan result, 1)
	go func() {
		count, _, err := b.CountEventsHLL(nostr.Filter{Kinds: []nostr.Kind{7}, Tags: nostr.TagMap{"e": {targetId}}}, 0)
		done <- result{count, err}
	}()

	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.Equal(t, uint32(3), res.count, fmt.Sprintf("got %d", res.count))
	case <-time.After(5 * time.Second):
		t.Fatal("CountEventsHLL didn't return")
	}
}
