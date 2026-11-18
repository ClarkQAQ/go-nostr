package sdk

import (
	"context"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore/slicestore"
	"github.com/stretchr/testify/require"
)

var _ interface {
	FetchProfileFromInput(context.Context, string) (ProfileMetadata, error)
} = System{}

func TestFetchProfileFromInputWithPetname(t *testing.T) {
	ctx := t.Context()
	sys := NewSystem()
	t.Cleanup(sys.Close)
	store := &slicestore.SliceStore{}
	require.NoError(t, store.Init(ctx))
	sys.Store = store

	owner, target := nostr.KeyOne.Public(), nostr.GetPublicKey(nostr.SecretKey{31: 2})
	follows := nostr.Event{
		PubKey: owner, Kind: nostr.KindFollowList, CreatedAt: 1,
		Tags: nostr.Tags{{"p", target.Hex(), "", "reader"}},
	}
	profile := nostr.Event{PubKey: target, Kind: 0, CreatedAt: 2, Content: `{"name":"Reader"}`}
	for _, event := range []nostr.Event{follows, profile} {
		event.ID = event.GetID()
		require.NoError(t, store.SaveEvent(ctx, event))
		require.NoError(t, sys.KVStore.Set(makeLastFetchKey(event.Kind, event.PubKey), encodeTimestamp(nostr.Now())))
	}

	resolved, err := sys.FetchProfileFromInputWithPetname(ctx, "~/reader", owner)
	require.NoError(t, err)
	require.Equal(t, target, resolved.PubKey)
	require.Equal(t, "Reader", resolved.Name)

	direct, err := sys.FetchProfileFromInput(ctx, target.Hex())
	require.NoError(t, err)
	require.Equal(t, resolved, direct)

	_, err = sys.FetchProfileFromInputWithPetname(ctx, "~/reader", nostr.ZeroPK)
	require.Error(t, err)
}
