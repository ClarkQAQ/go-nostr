package sdk

import (
	"context"

	"fiatjaf.com/nostr"
	cache_memory "fiatjaf.com/nostr/sdk/cache/memory"
)

type EventRef struct{ nostr.Pointer }

func (e EventRef) Value() string { return e.Pointer.AsTagReference() }

func (sys *System) FetchBookmarkList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, EventRef] {
	sys.bookmarkListCacheOnce.Do(func() {
		if sys.BookmarkListCache == nil {
			sys.BookmarkListCache = cache_memory.New[GenericList[string, EventRef]](1000)
		}
	})

	ml, _ := fetchGenericList(sys, ctx, pubkey, 10003, kind_10003, parseEventRef, sys.BookmarkListCache)
	return ml
}

func (sys *System) FetchProfileBadgesList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, EventRef] {
	sys.profileBadgesListCacheOnce.Do(func() {
		if sys.ProfileBadgesListCache == nil {
			sys.ProfileBadgesListCache = cache_memory.New[GenericList[string, EventRef]](1000)
		}
	})

	ml, _ := fetchGenericList(sys, ctx, pubkey, 10008, kind_10008, parseEventRef, sys.ProfileBadgesListCache)
	return ml
}

func (sys *System) FetchPinList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, EventRef] {
	sys.pinListCacheOnce.Do(func() {
		if sys.PinListCache == nil {
			sys.PinListCache = cache_memory.New[GenericList[string, EventRef]](1000)
		}
	})

	ml, _ := fetchGenericList(sys, ctx, pubkey, 10001, kind_10001, parseEventRef, sys.PinListCache)
	return ml
}

func (sys *System) FetchGitRepositoryList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, EventRef] {
	sys.gitRepositoryListCacheOnce.Do(func() {
		if sys.GitRepositoryListCache == nil {
			sys.GitRepositoryListCache = cache_memory.New[GenericList[string, EventRef]](1000)
		}
	})

	ml, _ := fetchGenericList(sys, ctx, pubkey, 10018, kind_10018, parseEventRef, sys.GitRepositoryListCache)
	return ml
}

func (sys *System) FetchFavoriteFollowSetsList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, EventRef] {
	sys.favoriteFollowSetsListCacheOnce.Do(func() {
		if sys.FavoriteFollowSetsListCache == nil {
			sys.FavoriteFollowSetsListCache = cache_memory.New[GenericList[string, EventRef]](1000)
		}
	})

	list, _ := fetchGenericList(sys, ctx, pubkey, 10021, kind_10021, parseFollowSetRef, sys.FavoriteFollowSetsListCache)
	return list
}

func parseFollowSetRef(tag nostr.Tag) (EventRef, bool) {
	if len(tag) < 2 || tag[0] != "a" {
		return EventRef{}, false
	}

	pointer, err := nostr.EntityPointerFromTag(tag)
	if err != nil || pointer.Kind != 30000 {
		return EventRef{}, false
	}

	return EventRef{Pointer: pointer}, true
}

func (sys *System) FetchFavoriteScrollsList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, EventRef] {
	sys.favoriteScrollsListCacheOnce.Do(func() {
		if sys.FavoriteScrollsListCache == nil {
			sys.FavoriteScrollsListCache = cache_memory.New[GenericList[string, EventRef]](1000)
		}
	})

	list, _ := fetchGenericList(sys, ctx, pubkey, 10027, kind_10027, parseFavoriteScrollRef, sys.FavoriteScrollsListCache)
	return list
}

func parseFavoriteScrollRef(tag nostr.Tag) (EventRef, bool) {
	if len(tag) < 2 || tag[0] != "e" {
		return EventRef{}, false
	}

	pointer, err := nostr.EventPointerFromTag(tag)
	if err != nil {
		return EventRef{}, false
	}
	pointer.Kind = nostr.KindScroll

	return EventRef{Pointer: pointer}, true
}

func parseEventRef(tag nostr.Tag) (evr EventRef, ok bool) {
	if len(tag) < 2 {
		return evr, false
	}
	switch tag[0] {
	case "e":
		pointer, err := nostr.EventPointerFromTag(tag)
		if err != nil {
			return evr, false
		}
		evr.Pointer = pointer
	case "a":
		pointer, err := nostr.EntityPointerFromTag(tag)
		if err != nil {
			return evr, false
		}
		evr.Pointer = pointer
	default:
		return evr, false
	}

	return evr, true
}
