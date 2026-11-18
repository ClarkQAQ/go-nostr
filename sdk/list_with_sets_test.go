package sdk

import (
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore/slicestore"
	cache_memory "fiatjaf.com/nostr/sdk/cache/memory"
	"github.com/stretchr/testify/require"
)

func TestFavoriteRelaysWithSetsFromStore(t *testing.T) {
	ctx := t.Context()
	sys := NewSystem()
	t.Cleanup(sys.Close)
	store := &slicestore.SliceStore{}
	require.NoError(t, store.Init(ctx))
	sys.Store = store

	cache := cache_memory.New[GenericList[string, ListItemOrSet[RelayURL]]](100)
	t.Cleanup(cache.Cache.Close)
	sys.FavoriteRelaysWithSetsListCache = cache
	owner, author := nostr.KeyOne.Public(), nostr.GetPublicKey(nostr.SecretKey{31: 2})
	pointer := nostr.EntityPointer{PublicKey: author, Kind: 30002, Identifier: "reading"}
	list := nostr.Event{
		PubKey: owner, Kind: 10012, CreatedAt: 1,
		Tags: nostr.Tags{nil, {"relay", "wss://direct.example"}, {"a", pointer.AsTagReference()}},
	}
	set := nostr.Event{
		PubKey: author, Kind: 30002, CreatedAt: 2,
		Tags: nostr.Tags{{"d", pointer.Identifier}, {"relay", "wss://from-set.example"}},
	}
	list.ID, set.ID = list.GetID(), set.GetID()
	require.NoError(t, store.SaveEvent(ctx, list))
	require.NoError(t, store.SaveEvent(ctx, set))
	require.NoError(t, sys.KVStore.Set(makeLastFetchKey(list.Kind, owner), encodeTimestamp(nostr.Now())))

	fetched := sys.FetchFavoriteRelaysWithSets(ctx, owner)
	require.Len(t, fetched.Items, 2)
	require.Equal(t, RelayURL("wss://direct.example"), fetched.Items[0].Item)
	require.Equal(t, author, fetched.Items[1].Set.PubKey)
	require.Equal(t, []RelayURL{"wss://from-set.example"}, fetched.Items[1].Set.Items)

	cache.Cache.Wait()
	cached, ok := cache.Get(owner)
	require.True(t, ok)
	require.Nil(t, cached.Items[1].Set.Event)
}
