package sdk

import (
	"context"

	"fiatjaf.com/nostr"
	cache_memory "fiatjaf.com/nostr/sdk/cache/memory"
)

type BlossomURL string

func (r BlossomURL) Value() string { return string(r) }

func (sys *System) FetchBlossomServerList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, BlossomURL] {
	sys.blossomServerListCacheOnce.Do(func() {
		if sys.BlossomServerListCache == nil {
			sys.BlossomServerListCache = cache_memory.New[GenericList[string, BlossomURL]](1000)
		}
	})

	list, _ := fetchGenericList(sys, ctx, pubkey, 10063, kind_10063, parseBlossomServerRef, sys.BlossomServerListCache)
	return list
}

func parseBlossomServerRef(tag nostr.Tag) (BlossomURL, bool) {
	if len(tag) < 2 || tag[0] != "server" {
		return "", false
	}

	serverURL, err := nostr.NormalizeHTTPURL(tag[1])
	if err != nil {
		return "", false
	}

	return BlossomURL(serverURL), true
}
