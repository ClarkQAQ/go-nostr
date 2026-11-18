package pebbledb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestFormatIsolation(t *testing.T) {
	for _, name := range []string{"pebble.concatenate", "nostr-counter-v1", "nostr-pebbledb3-v1", "nostr-pebbledb3-format3"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			// These fixtures only use Set, so only the persisted merger name matters.
			merger := *CounterMerger
			merger.Name = name
			old, err := pebble.Open(dir, &pebble.Options{Merger: &merger})
			require.NoError(t, err)
			key, value := []byte("old-key"), []byte("old database")
			require.NoError(t, old.Set(key, value, pebble.Sync))
			require.NoError(t, old.Close())

			_, err = OpenDir(dir)
			require.ErrorIs(t, err, ErrIncompatibleFormat)
			old, err = pebble.Open(dir, &pebble.Options{Merger: &merger, ReadOnly: true})
			require.NoError(t, err)
			defer old.Close()
			got, closer, err := old.Get(key)
			require.NoError(t, err)
			defer closer.Close()
			require.Equal(t, value, got)
		})
	}
}

func TestReopenFormat4AfterPackageRename(t *testing.T) {
	dir := t.TempDir()
	previous := *CounterMerger
	previous.Name = "nostr-pebbledb3-format4"
	db, err := pebble.Open(dir, &pebble.Options{Merger: &previous})
	require.NoError(t, err)
	require.NoError(t, db.Set([]byte("V"), []byte(`{"Version":4,"IndexedTags":{"topic":true}}`), pebble.Sync))
	require.NoError(t, db.Close())

	s, err := OpenDir(dir)
	require.NoError(t, err)
	defer s.Close()
	require.Equal(t, map[string]bool{"topic": true}, s.Options().IndexedTags)
	ev := nostr.Event{ID: nostr.ID{1}, Kind: 1, CreatedAt: 1, Content: "retained format"}
	require.NoError(t, s.SaveEvent(t.Context(), ev))
	count, err := s.CountEvents(t.Context(), nostr.Filter{Search: "format"})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestPersistIndexedTags(t *testing.T) {
	o := DefaultOptions(t.TempDir())
	o.IndexedTags = map[string]bool{"topic": true}
	db, err := Open(o)
	require.NoError(t, err)
	delete(o.IndexedTags, "topic")
	ev := nostr.Event{Kind: 1, Tags: nostr.Tags{{"topic", "one"}}}
	ev.SetID()
	require.NoError(t, db.SaveEvent(t.Context(), ev))
	require.True(t, db.Options().IndexedTags["topic"])
	require.NoError(t, db.Close())
	db, err = OpenDir(o.Dir)
	require.NoError(t, err)
	n, err := db.CountEvents(t.Context(), nostr.Filter{Tags: nostr.TagMap{"topic": {"one"}}})
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	require.NoError(t, db.Close())
	_, err = Open(o)
	require.ErrorContains(t, err, "IndexedTags")
}

func TestBackpressureCancellationAndRecovery(t *testing.T) {
	o := DefaultOptions(t.TempDir())
	o.MaxPendingDocs = 1
	o.IndexInterval = time.Hour
	db, err := Open(o)
	require.NoError(t, err)
	defer db.Close()
	// Hold the maintenance token to deterministically fill the searchable delta.
	db.maintenance <- struct{}{}
	ev := nostr.Event{Kind: 1, CreatedAt: 1, Content: "pending"}
	ev.SetID()
	require.NoError(t, db.SaveEvent(t.Context(), ev))
	next := ev
	next.CreatedAt++
	next.SetID()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	err = db.SaveEvent(ctx, next)
	cancel()
	<-db.maintenance
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, db.SaveEvent(t.Context(), next))
	require.NoError(t, db.FlushIndex(t.Context()))
	require.Zero(t, db.Stats().PendingDocs)
	n, err := db.CountEvents(t.Context(), nostr.Filter{Search: "PENDING"})
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
}

func TestPendingMonthKeepsLateArrivals(t *testing.T) {
	o := DefaultOptions(t.TempDir())
	o.SegmentDocs = 2
	o.IndexInterval = time.Hour
	s, err := Open(o)
	require.NoError(t, err)
	defer s.Close()
	s.maintenance <- struct{}{}
	defer func() { <-s.maintenance }()
	a := segmentFixtureEvent(1, 150, "first batch")
	b := segmentFixtureEvent(2, 250, "first batch")
	late := segmentFixtureEvent(3, 50, "late arrival")
	for _, ev := range []nostr.Event{a, b} {
		require.NoError(t, s.SaveEvent(t.Context(), ev))
	}
	start, ok := s.pickPendingMonth(false)
	require.True(t, ok)
	require.EqualValues(t, 150, start)
	snap := s.db.NewSnapshot()
	defer snap.Close()
	var docs []segmentDoc
	for _, ev := range []nostr.Event{b, a} {
		ref := searchRef{uint64(ev.CreatedAt), ev.ID, locatorRevision(t, s, ev.ID)}
		raw, err := segmentGet(snap, deltaKey(ref.ts, ref.id, ref.rev))
		require.NoError(t, err)
		docs = append(docs, segmentDoc{ref, raw})
	}
	// Reconcile a deletion and an earlier timestamp after taking the snapshot.
	require.NoError(t, s.DeleteEvent(t.Context(), a.ID))
	require.NoError(t, s.SaveEvent(t.Context(), late))
	meta := segmentMeta{month: searchMonth(start), size: uint64(len(a.Content) + len(b.Content))}
	require.NoError(t, s.publishSegment(t.Context(), snap, meta, docs, nil, nil, nil))
	start, ok = s.pickPendingMonth(true)
	require.True(t, ok)
	require.EqualValues(t, 50, start)
	built, err := s.buildReadySegment(t.Context(), true)
	require.NoError(t, err)
	require.True(t, built)
	require.Zero(t, s.Stats().PendingDocs)
	n, err := s.CountEvents(t.Context(), nostr.Filter{Search: "LATE"})
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

func TestStoreCloseWithOperations(t *testing.T) {
	o := DefaultOptions(t.TempDir())
	o.SegmentDocs = 4
	o.MaxPendingDocs = 8
	db, err := Open(o)
	require.NoError(t, err)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				ev := nostr.Event{Kind: 1, CreatedAt: nostr.Timestamp(i), Content: fmt.Sprintf("close %d %d", worker, i)}
				ev.SetID()
				if err := db.SaveEvent(t.Context(), ev); err != nil {
					if !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
					return
				}
				for _, err := range db.QueryEvents(t.Context(), nostr.Filter{Search: "close", Limit: 3}, 0) {
					if err != nil && !errors.Is(err, ErrClosed) {
						t.Error(err)
					}
				}
			}
		})
	}
	require.Eventually(t, func() bool { return db.Stats().EventsStored >= 10 }, 5*time.Second, time.Millisecond)
	require.NoError(t, db.Close())
	close(stop)
	wg.Wait()
	require.NoError(t, db.Close())
	require.ErrorIs(t, db.FlushIndex(t.Context()), ErrClosed)
	require.ErrorIs(t, db.DeleteEvent(t.Context(), nostr.ID{}), ErrClosed)
	_, err = db.CountEvents(t.Context(), nostr.Filter{})
	require.ErrorIs(t, err, ErrClosed)
}
