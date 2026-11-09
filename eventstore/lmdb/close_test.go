package lmdb

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore/internal"
	"github.com/stretchr/testify/require"
)

// Closing while queries (with nested store calls) are still iterating used to unmap memory under
// them and crash the whole process with SIGSEGV.
func TestCloseDuringQueries(t *testing.T) {
	b := &LMDBBackend{Path: t.TempDir()}
	require.NoError(t, b.Init())

	sk := nostr.Generate()
	for i := range 2000 {
		evt := nostr.Event{Kind: 1, CreatedAt: nostr.Timestamp(1000 + i), Content: fmt.Sprintf("hello %d", i)}
		require.NoError(t, evt.Sign(sk))
		require.NoError(t, b.SaveEvent(evt))
	}

	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n := 0
				for evt := range b.QueryEvents(nostr.Filter{Kinds: []nostr.Kind{1}}, 1000) {
					n++
					if n%200 == 0 {
						extra := nostr.Event{Kind: 1, CreatedAt: nostr.Now(), Content: fmt.Sprintf("nested %d %d", w, n)}
						extra.Sign(sk)
						b.SaveEvent(extra)
						b.DeleteEvent(evt.ID)
					}
				}
				if n == 0 {
					// closed
					return
				}
			}
		}()
	}

	time.Sleep(200 * time.Millisecond)
	b.Close()
	wg.Wait()

	require.ErrorIs(t, b.SaveEvent(nostr.Event{}), internal.ErrClosed)
}
