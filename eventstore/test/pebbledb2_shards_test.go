package test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	pebbledb2 "fiatjaf.com/nostr/eventstore/pebbledb2"
	"github.com/stretchr/testify/require"
)

func openSharded(t *testing.T, name string, shards int) *pebbledb2.PebbleStore {
	t.Helper()
	dir := dbpath + name
	os.RemoveAll(dir)
	opts := pebbledb2.DefaultOptions(dir)
	opts.WriterShards = shards
	db, err := pebbledb2.Open(opts)
	require.NoError(t, err)
	return db
}

// TestPebbleDB2_ConcurrentSameIDSave races N goroutines saving the very same
// event. Exactly one save may report success and the rollup counters must
// still agree with the number of stored events.
func TestPebbleDB2_ConcurrentSameIDSave(t *testing.T) {
	db := openSharded(t, "pebble2-sameid", 16)
	defer db.Close()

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
	for _, err := range errs {
		require.NoError(t, err)
	}

	// the event itself must exist exactly once
	got := eventstore.CollectEvents(db.QueryEvents(context.Background(), nostr.Filter{
		IDs: []nostr.ID{ev.ID},
	}, 10))
	require.Len(t, got, 1)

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

// TestPebbleDB2_SaveDeleteRace races saves and deletes of the same id. The
// store must never end up with two copies, and the counters must match the
// events that actually survived.
func TestPebbleDB2_SaveDeleteRace(t *testing.T) {
	db := openSharded(t, "pebble2-savedel", 16)
	defer db.Close()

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
					_ = db.SaveEvent(context.Background(), ev)
				} else {
					_ = db.DeleteEvent(context.Background(), ev.ID)
				}
			}(i)
		}
		wg.Wait()

		got := eventstore.CollectEvents(db.QueryEvents(context.Background(), nostr.Filter{
			IDs: []nostr.ID{ev.ID},
		}, 10))
		require.LessOrEqual(t, len(got), 1, "an id must never be stored twice")

		n, err := db.CountEvents(context.Background(), nostr.Filter{
			Authors: []nostr.PubKey{pk},
			Kinds:   []nostr.Kind{1},
		})
		require.NoError(t, err)
		all := eventstore.CollectEvents(db.QueryEvents(context.Background(), nostr.Filter{
			Authors: []nostr.PubKey{pk},
			Kinds:   []nostr.Kind{1},
		}, 1000))
		require.Equal(t, int64(len(all)), n, "counter must match the stored events")
	}
}

// TestPebbleDB2_ShardsEquivalence runs the same mixed workload against a
// single-writer store and a 16-shard store and requires identical results.
func TestPebbleDB2_ShardsEquivalence(t *testing.T) {
	type snapshot struct {
		events  []string
		counts  int64
		stored  int64
		deleted int64
	}
	// One author per worker, so every worker owns its own replace and delete
	// domain: the final state then depends only on the workload, not on how
	// the scheduler interleaved it. The keys are shared by both runs so the
	// two stores are written with exactly the same events.
	const workers = 60
	keys := make([]nostr.SecretKey, workers)
	for i := range keys {
		keys[i] = nostr.Generate()
	}

	run := func(shards int, name string) snapshot {
		db := openSharded(t, name, shards)
		defer db.Close()

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				sk := keys[i]
				mk := func(kind nostr.Kind, ts int64, content string) nostr.Event {
					ev := nostr.Event{
						Kind:      kind,
						CreatedAt: nostr.Timestamp(ts),
						Content:   content,
						Tags:      nostr.Tags{{"t", fmt.Sprintf("topic%d", i%7)}},
					}
					_ = ev.Sign(sk)
					return ev
				}
				switch i % 3 {
				case 0: // plain saves of a regular kind
					_ = db.SaveEvent(context.Background(), mk(1, 1_700_000_000, fmt.Sprintf("note %d", i)))
				case 1: // an older version, then a newer one through the replace path
					old := mk(0, 1_700_000_000, fmt.Sprintf("old %d", i))
					_ = db.SaveEvent(context.Background(), old)
					_, _ = db.ReplaceEvent(context.Background(), mk(0, 1_700_000_100, fmt.Sprintf("new %d", i)))
				default: // save then delete
					ev := mk(1, 1_700_000_200, fmt.Sprintf("temporary %d", i))
					_ = db.SaveEvent(context.Background(), ev)
					_ = db.DeleteEvent(context.Background(), ev.ID)
				}
			}(i)
		}
		wg.Wait()

		all := eventstore.CollectEvents(db.QueryEvents(context.Background(), nostr.Filter{}, 10_000))
		ids := make([]string, 0, len(all))
		for _, ev := range all {
			ids = append(ids, ev.ID.Hex())
		}
		counts, err := db.CountEvents(context.Background(), nostr.Filter{Kinds: []nostr.Kind{1}})
		require.NoError(t, err)
		stats := db.Stats()
		return snapshot{events: ids, counts: counts, stored: stats.EventsStored, deleted: stats.EventsDeleted}
	}

	one := run(1, "pebble2-eq1")
	many := run(16, "pebble2-eq16")
	require.Equal(t, len(one.events), len(many.events), "shard count must not change stored events")
	require.ElementsMatch(t, one.events, many.events, "shard count must not change the event set")
	require.Equal(t, one.counts, many.counts)
	require.Equal(t, one.stored, many.stored)
	require.Equal(t, one.deleted, many.deleted)
}

// TestPebbleDB2_IDFilterSurvivesReopen checks the dedup filter is rebuilt
// from the locator index: after a reopen a duplicate must still be a
// duplicate, and an id deleted earlier must be storable again.
func TestPebbleDB2_IDFilterSurvivesReopen(t *testing.T) {
	dir := dbpath + "pebble2-filter-reopen"
	os.RemoveAll(dir)
	opts := pebbledb2.DefaultOptions(dir)
	opts.WriterShards = 8

	db, err := pebbledb2.Open(opts)
	require.NoError(t, err)
	sk := sk3
	ev := nostr.Event{Kind: 1, CreatedAt: 1_700_000_000, Content: "persist me"}
	require.NoError(t, ev.Sign(sk))
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	require.NoError(t, db.Close())

	db, err = pebbledb2.Open(opts)
	require.NoError(t, err)

	// duplicate after reopen must not be stored again
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	n, err := db.CountEvents(context.Background(), nostr.Filter{Kinds: []nostr.Kind{1}})
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "reopened store must still dedup")

	// a deleted id must be storable again even though the filter keeps its bits
	require.NoError(t, db.DeleteEvent(context.Background(), ev.ID))
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	got := eventstore.CollectEvents(db.QueryEvents(context.Background(), nostr.Filter{IDs: []nostr.ID{ev.ID}}, 10))
	require.Len(t, got, 1, "a deleted then re-saved event must be visible again")
	n, err = db.CountEvents(context.Background(), nostr.Filter{Authors: []nostr.PubKey{ev.PubKey}, Kinds: []nostr.Kind{1}})
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.NoError(t, db.Close())
}

// TestPebbleDB2_SyncModes covers option resolution and the durability of the
// interval mode: data committed without a per-commit fsync must still be
// there after a clean close and reopen.
func TestPebbleDB2_SyncModes(t *testing.T) {
	dir := dbpath + "pebble2-syncmodes"
	os.RemoveAll(dir)

	maxShards := min(32, runtime.GOMAXPROCS(0))

	// option resolution: SyncModeAuto follows WALSync, explicit values win.
	// The shard count in commit mode follows the probed sync cost of the
	// volume, so it is checked as a range rather than a fixed number.
	for _, tc := range []struct {
		walsync bool
		mode    string
		want    string
		shards  int // 0 means "probed: 1 or maxShards"
	}{
		{true, "", pebbledb2.SyncModeCommit, 0},
		{false, "", pebbledb2.SyncModeNone, maxShards},
		{true, pebbledb2.SyncModeInterval, pebbledb2.SyncModeInterval, maxShards},
	} {
		opts := pebbledb2.DefaultOptions(dir + "-probe")
		opts.WALSync = tc.walsync
		opts.SyncMode = tc.mode
		os.RemoveAll(opts.Dir)
		db, err := pebbledb2.Open(opts)
		require.NoError(t, err)
		eff := db.Options()
		require.Equal(t, tc.want, eff.SyncMode)
		if tc.shards == 0 {
			require.Contains(t, []int{1, maxShards}, eff.WriterShards, "shards for %s", tc.want)
		} else {
			require.Equal(t, tc.shards, eff.WriterShards, "shards for %s", tc.want)
		}
		require.NoError(t, db.Close())
		os.RemoveAll(opts.Dir)
	}

	opts := pebbledb2.DefaultOptions(dir)
	opts.SyncMode = pebbledb2.SyncModeInterval
	opts.SyncInterval = time.Millisecond
	opts.WriterShards = 8

	db, err := pebbledb2.Open(opts)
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

	db, err = pebbledb2.Open(opts)
	require.NoError(t, err)
	defer db.Close()
	n, err := db.CountEvents(context.Background(), nostr.Filter{})
	require.NoError(t, err)
	require.Equal(t, int64(N), n, "interval mode must not lose committed events")
}

// TestPebbleDB2_HighPerfOptions pins the high-performance profile: the cache
// and write-group sizes it promises and the maximum-throughput write
// pipeline it selects (every core, interval-synced WAL).
func TestPebbleDB2_HighPerfOptions(t *testing.T) {
	dir := dbpath + "pebble2-highperf"
	os.RemoveAll(dir)
	defer os.RemoveAll(dir)

	opts := pebbledb2.HighPerfOptions(dir)
	db, err := pebbledb2.Open(opts)
	require.NoError(t, err)
	defer db.Close()

	eff := db.Options()
	require.Equal(t, int64(2<<30), eff.CacheSize)
	require.Equal(t, uint64(128<<20), eff.MemTableSize)
	require.Equal(t, 4, eff.MaxConcurrentCompactions)
	require.Equal(t, 2048, eff.WriteGroupMax)
	require.Equal(t, int64(256<<20), eff.DedupFilterSize)
	require.Equal(t, pebbledb2.SyncModeInterval, eff.SyncMode)
	require.Equal(t, 20*time.Millisecond, eff.SyncInterval)
	require.Equal(t, min(32, runtime.GOMAXPROCS(0)), eff.WriterShards)

	// the profile must still be a working store
	ev := nostr.Event{Kind: 1, CreatedAt: 1_700_000_000, Content: "high perf"}
	require.NoError(t, ev.Sign(sk3))
	require.NoError(t, db.SaveEvent(context.Background(), ev))
	got := eventstore.CollectEvents(db.QueryEvents(context.Background(), nostr.Filter{IDs: []nostr.ID{ev.ID}}, 10))
	require.Len(t, got, 1)
}
