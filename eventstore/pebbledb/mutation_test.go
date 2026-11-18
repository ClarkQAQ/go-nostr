package pebbledb

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"fiatjaf.com/nostr/eventstore/codec/betterbinary"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func mutationTestStore(t *testing.T) (*PebbleStore, Options) {
	t.Helper()
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.IndexInterval = time.Hour
	db, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, opts
}

func preparedMutation(t *testing.T, s *PebbleStore, kind mutationKind, ev nostr.Event) *mutationRequest {
	t.Helper()
	req := &mutationRequest{kind: kind, id: ev.ID, event: ev}
	if kind != deleteEvent {
		req.body = make([]byte, 8+betterbinary.Measure(ev))
		require.NoError(t, betterbinary.Marshal(ev, req.body[8:]))
		req.keys = indexKeysFor(&ev, s.indexedTag)
	}
	return req
}

func locatorRevision(t *testing.T, s *PebbleStore, id nostr.ID) uint64 {
	t.Helper()
	v, c, err := s.db.Get(locatorKey(id[:]))
	require.NoError(t, err)
	defer c.Close()
	require.Len(t, v, 16)
	return binary.BigEndian.Uint64(v[8:])
}

func TestMutationGroupObservesPendingVersions(t *testing.T) {
	s, _ := mutationTestStore(t)
	// The indexer and writer use separate transactions. Hold maintenance so
	// all delta accounting below is deterministic.
	s.maintenance <- struct{}{}
	defer func() { <-s.maintenance }()
	a := nostr.Event{ID: nostr.ID{2}, Kind: 30023, CreatedAt: 103, Content: "old"}
	b := nostr.Event{ID: nostr.ID{1}, Kind: 30023, CreatedAt: 103, Content: "winner", Tags: nostr.Tags{{"d", ""}}}
	spoof := b
	spoof.CreatedAt = 0
	spoof.Tags = nostr.Tags{{"d", "elsewhere"}}
	requests := []*mutationRequest{
		preparedMutation(t, s, saveEvent, a),
		preparedMutation(t, s, saveEvent, a),
		preparedMutation(t, s, deleteEvent, a),
		preparedMutation(t, s, saveEvent, a),
		preparedMutation(t, s, replaceEvent, b),
		preparedMutation(t, s, saveEvent, a),
		preparedMutation(t, s, replaceEvent, spoof),
		preparedMutation(t, s, deleteEvent, b),
		preparedMutation(t, s, saveEvent, b),
	}
	w := mutationWriter{store: s}
	results, err := w.commit(requests)
	require.NoError(t, err)
	require.True(t, requests[0].inserted)
	require.False(t, requests[1].inserted)
	require.True(t, requests[3].inserted)
	for _, i := range []int{4, 6} {
		require.Len(t, results[i].deleted, 1)
		require.Equal(t, a.ID, results[i].deleted[0].ID)
	}
	require.EqualValues(t, 5, locatorRevision(t, s, b.ID))
	n, err := s.CountEvents(context.Background(), nostr.Filter{Authors: []nostr.PubKey{b.PubKey}, Kinds: []nostr.Kind{b.Kind}})
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	st := s.Stats()
	require.EqualValues(t, 5, st.EventsStored)
	require.EqualValues(t, 4, st.EventsDeleted)
	require.EqualValues(t, 1, st.PendingDocs)
	require.EqualValues(t, len(b.Content), st.PendingBytes)
}

func TestMutationFailureRollsBackWholeGroup(t *testing.T) {
	s, _ := mutationTestStore(t)
	e := nostr.Event{ID: nostr.ID{1}, Content: "rollback"}
	f := e
	f.ID = nostr.ID{2}
	w := mutationWriter{store: s, loaded: true, revision: math.MaxUint64 - 1}
	_, err := w.commit([]*mutationRequest{preparedMutation(t, s, saveEvent, e), preparedMutation(t, s, saveEvent, f)})
	require.Error(t, err)
	for _, ev := range []nostr.Event{e, f} {
		_, _, err = s.db.Get(locatorKey(ev.ID[:]))
		require.ErrorIs(t, err, pebble.ErrNotFound)
	}
	require.Zero(t, s.Stats().EventsStored)
	require.Zero(t, s.Stats().PendingDocs)
}

func TestMutationReopenDeleteAndHLL(t *testing.T) {
	ctx := context.Background()
	s, o := mutationTestStore(t)
	ref := strings.Repeat("c", 64)
	e := nostr.Event{ID: nostr.ID{3}, PubKey: nostr.PubKey{12: 0xf1, 13: 0x8e}, Kind: 3, CreatedAt: 2, Tags: nostr.Tags{{"p", ref}}, Content: "contacts"}
	_, err := s.ReplaceEvent(ctx, e)
	require.NoError(t, err)
	require.ErrorIs(t, s.SaveEvent(ctx, e), eventstore.ErrDupEvent)
	rev := locatorRevision(t, s, e.ID)
	hf := nostr.Filter{Kinds: []nostr.Kind{3}, Tags: nostr.TagMap{"p": {ref}}}
	count, sketch, err := s.CountEventsHLL(ctx, hf, 20)
	require.NoError(t, err)
	require.NotNil(t, sketch)
	require.EqualValues(t, 1, count)
	require.NoError(t, s.Close())
	s, err = Open(o)
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, s.DeleteEvent(ctx, e.ID))
	_, _, err = s.db.Get(locatorKey(e.ID[:]))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	count, sketch, err = s.CountEventsHLL(ctx, hf, 20)
	require.NoError(t, err)
	require.NotNil(t, sketch)
	require.EqualValues(t, 1, count)
	require.NoError(t, s.SaveEvent(ctx, e))
	require.Greater(t, locatorRevision(t, s, e.ID), rev)
}

func TestConcurrentMutationsPreserveCounters(t *testing.T) {
	ctx := context.Background()
	s, _ := mutationTestStore(t)
	ev := nostr.Event{ID: nostr.ID{7}, Kind: 30023, CreatedAt: 10, Content: "concurrent"}
	var wg sync.WaitGroup
	errs := make(chan error, 60)
	for i := range 60 {
		wg.Go(func() {
			var err error
			switch i % 3 {
			case 0:
				err = s.SaveEvent(ctx, ev)
			case 1:
				_, err = s.ReplaceEvent(ctx, ev)
			case 2:
				err = s.DeleteEvent(ctx, ev.ID)
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, eventstore.ErrDupEvent) {
			require.NoError(t, err)
		}
	}
	if err := s.SaveEvent(ctx, ev); !errors.Is(err, eventstore.ErrDupEvent) {
		require.NoError(t, err)
	}
	f := nostr.Filter{Authors: []nostr.PubKey{ev.PubKey}, Kinds: []nostr.Kind{ev.Kind}}
	count, err := s.CountEvents(ctx, f)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	var actual int
	for found, err := range s.QueryEvents(ctx, f, 10) {
		require.NoError(t, err)
		require.Equal(t, ev.ID, found.ID)
		actual++
	}
	require.Equal(t, 1, actual)
}

func TestReplaceReadsOnlyOneCoordinate(t *testing.T) {
	o := DefaultOptions(t.TempDir())
	o.SyncMode = SyncModeNone
	o.MaxScanKeys = 1
	o.IndexedTags = map[string]bool{}
	s, err := Open(o)
	require.NoError(t, err)
	defer s.Close()
	ev := nostr.Event{Kind: 30023, CreatedAt: 100}
	for i := range 1024 {
		ev.Tags = nostr.Tags{{"d", strconv.Itoa(i)}}
		ev.SetID()
		require.NoError(t, s.SaveEvent(t.Context(), ev))
	}
	priorID := ev.ID
	ev.CreatedAt++
	ev.SetID()
	before := s.Stats()
	deleted, err := s.ReplaceEvent(t.Context(), ev)
	require.NoError(t, err)
	require.Len(t, deleted, 1)
	require.Equal(t, priorID, deleted[0].ID)
	after := s.Stats()
	require.EqualValues(t, 1, after.KeysScanned-before.KeysScanned)
	require.EqualValues(t, 1, after.EventsLoaded-before.EventsLoaded)
}
