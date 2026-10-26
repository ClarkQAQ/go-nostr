package nipcd

import (
	"testing"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

func TestRoundTrip(t *testing.T) {
	evt := nostr.Event{
		Kind: KindSlashCommand,
		Tags: nostr.Tags{
			{"d", "8f2c1a"},
			{"command", "ban"},
			{"title", "Ban a user"},
			{"description", "Removes a user."},
			{"arg", "target", "pubkey", "required", "Who to ban"},
			{"arg", "mode", "enum", "optional", "How", "soft", "hard"},
			{"arg", "reason", "text", "optional", "Why"},
			{"s", "kind:9"},
			{"s", "tag:h:62af9b0"},
		},
	}

	cmd, err := ParseSlashCommand(evt)
	require.NoError(t, err)
	require.Equal(t, "8f2c1a", cmd.Event.Tags.GetD())
	require.Equal(t, "ban", cmd.Command)
	require.Len(t, cmd.Args, 3)
	require.True(t, cmd.Args[0].Required)
	require.Equal(t, []string{"soft", "hard"}, cmd.Args[1].Choices)

	require.Equal(t, evt.Tags, cmd.ToEvent().Tags)

	cmd2, err := ParseSlashCommand(cmd.ToEvent())
	require.NoError(t, err)
	cmd.Event, cmd2.Event = nil, nil
	require.Equal(t, cmd, cmd2)

	_, err = ParseSlashCommand(nostr.Event{Kind: KindSlashCommand, Tags: nostr.Tags{{"d", "x"}}})
	require.Error(t, err)
}
