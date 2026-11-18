package test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"fiatjaf.com/nostr/eventstore/pebbledb"
	"github.com/stretchr/testify/require"
)

func openGrouped(t *testing.T, groupSize int) *pebbledb.PebbleStore {
	t.Helper()
	opts := pebbledb.DefaultOptions(t.TempDir())
	opts.WriteGroupMax = groupSize
	db, err := pebbledb.Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

// TestPebbleDBConcurrentSameIDSave races N goroutines saving the very same
// event. Exactly one save may report success and the rollup counters must
// still agree with the number of stored events.
func TestPebbleDBConcurrentSameIDSave(t *testing.T) {
	db := openGrouped(t, 16)

	sk := sk3
	pk := nostr.GetPublicKey(sk)
	ev := nostr.Event{Kind: 1, CreatedAt: 1_700_000_000, Content: "duplicate me"}
	require.NoError(t, ev.Sign(sk))

	const N = 64
	var wg sync.WaitGroup
	errs := make([]error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.SaveEvent(context.Background(), ev)
		}(i)
	}
	wg.Wait()
	successes := 0
	for _, err := range errs {
		if err == nil {
			successes++
			continue
		}
		require.ErrorIs(t, err, eventstore.ErrDupEvent)
	}
	require.Equal(t, 1, successes)

	// The event is visible once.
	got := queryIDs(t, db, nostr.Filter{
		IDs: []nostr.ID{ev.ID},
	})
	require.Equal(t, []nostr.ID{ev.ID}, got)

	// rollup counter for the day/hour window must not double count
	n, err := db.CountEvents(context.Background(), nostr.Filter{
		Kinds: []nostr.Kind{1},
		Since: ev.CreatedAt - 60,
		Until: ev.CreatedAt + 60,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "rollup counters must count the event once")

	// author+kind counter must not double count either
	n, err = db.CountEvents(context.Background(), nostr.Filter{
		Authors: []nostr.PubKey{pk},
		Kinds:   []nostr.Kind{1},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "author counter must count the event once")
}

// TestPebbleDBSaveDeleteRace races saves and deletes of the same id. The
// store must never end up with two copies, and the counters must match the
// events that actually survived.
func TestPebbleDBSaveDeleteRace(t *testing.T) {
	db := openGrouped(t, 16)

	sk := sk3
	pk := nostr.GetPublicKey(sk)

	const N = 32
	for round := 0; round < 8; round++ {
		ev := nostr.Event{
			Kind:      1,
			CreatedAt: nostr.Timestamp(1_700_000_000 + round),
			Content:   fmt.Sprintf("round %d", round),
		}
		require.NoError(t, ev.Sign(sk))

		var wg sync.WaitGroup
		for i := 0; i < N; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if i%2 == 0 {
					if err := db.SaveEvent(context.Background(), ev); err != nil && !errors.Is(err, eventstore.ErrDupEvent) {
						t.Errorf("save: %v", err)
					}
				} else if err := db.DeleteEvent(context.Background(), ev.ID); err != nil {
					t.Errorf("delete: %v", err)
				}
			}(i)
		}
		wg.Wait()

		got := queryIDs(t, db, nostr.Filter{
			IDs: []nostr.ID{ev.ID},
		})
		if len(got) != 0 {
			require.Equal(t, []nostr.ID{ev.ID}, got)
		}

		n, err := db.CountEvents(context.Background(), nostr.Filter{
			Authors: []nostr.PubKey{pk},
			Kinds:   []nostr.Kind{1},
		})
		require.NoError(t, err)
		all := queryIDs(t, db, nostr.Filter{
			Authors: []nostr.PubKey{pk},
			Kinds:   []nostr.Kind{1},
		})
		require.Equal(t, int64(len(all)), n, "counter must match the stored events")
	}
}

func TestPebbleDBWriteGroupEquivalence(t *testing.T) {
	type snapshot struct {
		ids                    []nostr.ID
		count, stored, deleted int64
	}
	const workers = 60
	ctx := context.Background()
	// Each worker owns an author so the expected state is independent of scheduling.
	run := func(groupSize int) snapshot {
		db := openGrouped(t, groupSize)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Go(func() {
				pk := nostr.PubKey{byte(i + 1)}
				id := uint64(2*i + 1)
				switch i % 3 {
				case 0:
					ev := mkEvent(id, pk, 1, "", "", 100, "regular")
					if err := db.SaveEvent(ctx, ev); err != nil {
						t.Errorf("save regular: %v", err)
					}
				case 1:
					older := mkEvent(id, pk, 0, "", "", 100, "old")
					newer := mkEvent(id+1, pk, 0, "", "", 200, "new")
					if err := db.SaveEvent(ctx, older); err != nil {
						t.Errorf("save older: %v", err)
						return
					}
					if _, err := db.ReplaceEvent(ctx, newer); err != nil {
						t.Errorf("replace: %v", err)
					}
				default:
					temporary := mkEvent(id, pk, 1, "", "", 200, "temporary")
					if err := db.SaveEvent(ctx, temporary); err != nil {
						t.Errorf("save temporary: %v", err)
						return
					}
					if err := db.DeleteEvent(ctx, temporary.ID); err != nil {
						t.Errorf("delete: %v", err)
					}
				}
			})
		}
		wg.Wait()
		ids := queryIDs(t, db, nostr.Filter{})
		count, err := db.CountEvents(ctx, nostr.Filter{Kinds: []nostr.Kind{1}})
		require.NoError(t, err)
		stats := db.Stats()
		return snapshot{ids: ids, count: count, stored: stats.EventsStored, deleted: stats.EventsDeleted}
	}

	single := run(1)
	require.Len(t, single.ids, 40)
	require.EqualValues(t, 20, single.count)
	require.EqualValues(t, 80, single.stored)
	require.EqualValues(t, 40, single.deleted)
	require.Equal(t, single, run(16))
}

func TestPebbleDBIDFilterSurvivesReopen(t *testing.T) {
	opts := pebbledb.DefaultOptions(t.TempDir())

	db, err := pebbledb.Open(opts)
	require.NoError(t, err)
	sk := sk3
	ev := nostr.Event{Kind: 1, CreatedAt: 1_700_000_000, Content: "persist me"}
	require.NoError(t, ev.Sign(sk))
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	require.NoError(t, db.Close())

	db, err = pebbledb.Open(opts)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.ErrorIs(t, db.SaveEvent(context.Background(), ev), eventstore.ErrDupEvent)
	n, err := db.CountEvents(context.Background(), nostr.Filter{Kinds: []nostr.Kind{1}})
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "reopened store must still dedup")

	// a deleted id must be storable again even though the filter keeps its bits
	require.NoError(t, db.DeleteEvent(context.Background(), ev.ID))
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	got := queryIDs(t, db, nostr.Filter{IDs: []nostr.ID{ev.ID}})
	require.Equal(t, []nostr.ID{ev.ID}, got)
	n, err = db.CountEvents(context.Background(), nostr.Filter{Authors: []nostr.PubKey{ev.PubKey}, Kinds: []nostr.Kind{1}})
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// TestPebbleDBSyncModes covers option resolution and the durability of the
// interval mode: data committed without a per-commit fsync must still be
// there after a clean close and reopen.
func TestPebbleDBSyncModes(t *testing.T) {
	for _, tc := range []struct{ mode, want string }{
		{"", pebbledb.SyncModeCommit},
		{pebbledb.SyncModeCommit, pebbledb.SyncModeCommit},
		{pebbledb.SyncModeInterval, pebbledb.SyncModeInterval},
		{pebbledb.SyncModeNone, pebbledb.SyncModeNone},
	} {
		db, err := pebbledb.Open(pebbledb.Options{Dir: t.TempDir(), SyncMode: tc.mode})
		require.NoError(t, err)
		require.Equal(t, tc.want, db.Options().SyncMode)
		require.NoError(t, db.Close())
	}
	_, err := pebbledb.Open(pebbledb.Options{Dir: t.TempDir(), SyncMode: "invalid"})
	require.Error(t, err)

	opts := pebbledb.DefaultOptions(t.TempDir())
	opts.SyncMode = pebbledb.SyncModeInterval
	opts.SyncInterval = time.Millisecond

	db, err := pebbledb.Open(opts)
	require.NoError(t, err)
	const N = 500
	for i := 0; i < N; i++ {
		ev := nostr.Event{
			Kind:      1,
			CreatedAt: nostr.Timestamp(1_700_000_000 + i),
			Content:   fmt.Sprintf("interval %d", i),
		}
		require.NoError(t, ev.Sign(sk3))
		require.NoError(t, db.SaveEvent(context.Background(), ev))
	}
	require.NoError(t, db.Close())

	db, err = pebbledb.Open(opts)
	require.NoError(t, err)
	defer db.Close()
	n, err := db.CountEvents(context.Background(), nostr.Filter{})
	require.NoError(t, err)
	require.Equal(t, int64(N), n, "interval mode must not lose committed events")
}

func TestPebbleDBHighPerfOptions(t *testing.T) {
	opts := pebbledb.HighPerfOptions(t.TempDir())
	db, err := pebbledb.Open(opts)
	require.NoError(t, err)
	defer db.Close()

	eff := db.Options()
	require.Equal(t, int64(2<<30), eff.CacheSize)
	require.Equal(t, uint64(128<<20), eff.MemTableSize)
	require.Equal(t, 4, eff.MaxConcurrentCompactions)
	require.Equal(t, 2048, eff.WriteGroupMax)
	require.Equal(t, 64, eff.MaxConcurrentQueries)
	require.Equal(t, pebbledb.SyncModeInterval, eff.SyncMode)
	require.Equal(t, 20*time.Millisecond, eff.SyncInterval)
	require.Equal(t, 5000, eff.MaxLimit)

	// the profile must still be a working store
	ev := nostr.Event{Kind: 1, CreatedAt: 1_700_000_000, Content: "high perf"}
	require.NoError(t, ev.Sign(sk3))
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	got := queryIDs(t, db, nostr.Filter{IDs: []nostr.ID{ev.ID}})
	require.Equal(t, []nostr.ID{ev.ID}, got)
}
