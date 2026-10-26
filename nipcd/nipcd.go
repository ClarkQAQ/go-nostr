package nipcd

import (
	"fmt"

	"fiatjaf.com/nostr"
)

const (
	KindSlashCommand               nostr.Kind = 31992
	KindInstalledSlashCommandsList nostr.Kind = 10992
)

type ArgType string

const (
	ArgPubKey  ArgType = "pubkey"
	ArgEvent   ArgType = "event"
	ArgAddress ArgType = "address"
	ArgRelay   ArgType = "relay"
	ArgNumber  ArgType = "number"
	ArgBool    ArgType = "bool"
	ArgEnum    ArgType = "enum"
	ArgWord    ArgType = "word"
	ArgText    ArgType = "text"
)

// Arg is an argument declared by a slash command definition through an "arg" tag:
// ["arg", <name>, <type>, "required" | "optional", <label>, <choice>...]
type Arg struct {
	Name     string
	Type     ArgType
	Required bool
	Label    string
	Choices  []string // only for ArgEnum
}

// SlashCommand is a kind:31992 slash command definition.
type SlashCommand struct {
	Event *nostr.Event // the event this was parsed from, nil if built manually

	Identifier  string
	Command     string // without the leading slash
	Title       string
	Description string
	Args        []Arg
	Scopes      []string // like "kind:9", "relay:wss://...", "author:<pubkey>", "tag:h:<value>"
	Ignores     []string
}

// ParseSlashCommand parses a kind:31992 event into a SlashCommand.
// It fails if the event has the wrong kind or no "command" tag.
func ParseSlashCommand(evt nostr.Event) (SlashCommand, error) {
	cmd := SlashCommand{Event: &evt}

	if evt.Kind != KindSlashCommand {
		return cmd, fmt.Errorf("expected kind %d, got %d", KindSlashCommand, evt.Kind)
	}

	for _, tag := range evt.Tags {
		if len(tag) < 2 {
			continue
		}

		switch tag[0] {
		case "d":
			cmd.Identifier = tag[1]
		case "command":
			cmd.Command = tag[1]
		case "title":
			cmd.Title = tag[1]
		case "description":
			cmd.Description = tag[1]
		case "arg":
			arg := Arg{Name: tag[1], Type: ArgText}
			if len(tag) > 2 && tag[2] != "" {
				arg.Type = ArgType(tag[2])
			}
			if len(tag) > 3 {
				arg.Required = tag[3] == "required"
			}
			if len(tag) > 4 {
				arg.Label = tag[4]
			}
			if len(tag) > 5 {
				arg.Choices = tag[5:]
			}
			cmd.Args = append(cmd.Args, arg)
		case "s":
			if tag[1] != "" {
				cmd.Scopes = append(cmd.Scopes, tag[1])
			}
		case "ignore":
			if tag[1] != "" {
				cmd.Ignores = append(cmd.Ignores, tag[1])
			}
		}
	}

	if cmd.Command == "" {
		return cmd, fmt.Errorf("missing 'command' tag")
	}

	return cmd, nil
}

// ToEvent returns an unsigned kind:31992 event representing this SlashCommand.
func (cmd SlashCommand) ToEvent() nostr.Event {
	tags := make(nostr.Tags, 0, 5+len(cmd.Args)+len(cmd.Scopes)+len(cmd.Ignores))
	tags = append(tags,
		nostr.Tag{"d", cmd.Identifier},
		nostr.Tag{"command", cmd.Command},
		nostr.Tag{"title", cmd.Title},
		nostr.Tag{"description", cmd.Description},
	)

	for _, arg := range cmd.Args {
		typ := arg.Type
		if typ == "" {
			typ = ArgText
		}
		req := "optional"
		if arg.Required {
			req = "required"
		}
		tag := nostr.Tag{"arg", arg.Name, string(typ), req, arg.Label}
		if typ == ArgEnum {
			tag = append(tag, arg.Choices...)
		}
		tags = append(tags, tag)
	}

	for _, s := range cmd.Scopes {
		tags = append(tags, nostr.Tag{"s", s})
	}

	for _, ig := range cmd.Ignores {
		tags = append(tags, nostr.Tag{"ignore", ig})
	}

	return nostr.Event{
		Kind:      KindSlashCommand,
		CreatedAt: nostr.Now(),
		Tags:      tags,
	}
}
