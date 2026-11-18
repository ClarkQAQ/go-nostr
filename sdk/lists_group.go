package sdk

import (
	"context"

	"fiatjaf.com/nostr"
	cache_memory "fiatjaf.com/nostr/sdk/cache/memory"
)

type GroupRef struct {
	GroupId string
	Relay   string
	Name    string
}

func (gr GroupRef) Value() string { return gr.Relay + "/" + gr.GroupId }

func (sys *System) FetchSimpleGroupsList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, GroupRef] {
	sys.simpleGroupsListCacheOnce.Do(func() {
		if sys.SimpleGroupsListCache == nil {
			sys.SimpleGroupsListCache = cache_memory.New[GenericList[string, GroupRef]](1000)
		}
	})

	list, _ := fetchGenericList(sys, ctx, pubkey, nostr.KindSimpleGroupList, kind_10009, parseGroupRef, sys.SimpleGroupsListCache)
	return list
}

func parseGroupRef(tag nostr.Tag) (gr GroupRef, ok bool) {
	if len(tag) < 3 || tag[0] != "group" {
		return gr, false
	}

	gr.GroupId = tag[1]
	gr.Relay = nostr.NormalizeURL(tag[2])
	if len(tag) > 3 {
		gr.Name = tag[3]
	}
	return gr, true
}
