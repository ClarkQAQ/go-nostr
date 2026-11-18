package sdk

import (
	"context"
	"sync"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nipcd"
	cache_memory "fiatjaf.com/nostr/sdk/cache/memory"
)

// SlashCommandRef is an entry in a kind:10992 installed slash commands list.
// Command is nil until the kind:31992 definition it points to is fetched.
type SlashCommandRef struct {
	Pointer nostr.EntityPointer
	Command *nipcd.SlashCommand
}

func (r SlashCommandRef) Value() string { return r.Pointer.AsTagReference() }

func parseSlashCommandRef(tag nostr.Tag) (ref SlashCommandRef, ok bool) {
	if len(tag) < 2 || tag[0] != "a" {
		return ref, false
	}

	pointer, err := nostr.EntityPointerFromTag(tag)
	if err != nil || pointer.Kind != nipcd.KindSlashCommand {
		return ref, false
	}

	ref.Pointer = pointer
	return ref, true
}

// FetchInstalledSlashCommandsList returns the pointers in a user's kind:10992 list.
func (sys *System) FetchInstalledSlashCommandsList(ctx context.Context, pubkey nostr.PubKey) GenericList[string, SlashCommandRef] {
	sys.installedSlashCommandsListCacheOnce.Do(func() {
		if sys.InstalledSlashCommandsListCache == nil {
			sys.InstalledSlashCommandsListCache = cache_memory.New[GenericList[string, SlashCommandRef]](1000)
		}
	})

	list, _ := fetchGenericList(sys, ctx, pubkey, nipcd.KindInstalledSlashCommandsList, kind_10992, parseSlashCommandRef, sys.InstalledSlashCommandsListCache)
	return list
}

// FetchInstalledSlashCommands loads the kind:10992 installed slash commands list and fetches each
// referenced kind:31992 definition, returning them parsed.
// Definitions that couldn't be found or failed to parse are skipped.
func (sys *System) FetchInstalledSlashCommands(ctx context.Context, pubkey nostr.PubKey) []SlashCommandRef {
	list := sys.FetchInstalledSlashCommandsList(ctx, pubkey)

	results := make([]SlashCommandRef, len(list.Items))
	wg := sync.WaitGroup{}
	for i, ref := range list.Items {
		wg.Add(1)
		go func(i int, ref SlashCommandRef) {
			defer wg.Done()

			evt, _, _ := sys.FetchSpecificEvent(ctx, ref.Pointer, FetchSpecificEventParameters{
				SaveToLocalStore: true,
			})
			if evt == nil {
				return
			}

			if cmd, err := nipcd.ParseSlashCommand(*evt); err == nil {
				results[i] = SlashCommandRef{Pointer: ref.Pointer, Command: &cmd}
			}
		}(i, ref)
	}
	wg.Wait()

	commands := make([]SlashCommandRef, 0, len(results))
	for _, ref := range results {
		if ref.Command != nil {
			commands = append(commands, ref)
		}
	}
	return commands
}
