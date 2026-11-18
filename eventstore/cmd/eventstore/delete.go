package main

import (
	"context"
	"fmt"
	"os"

	"fiatjaf.com/nostr"
	"github.com/urfave/cli/v3"
)

var delete_ = &cli.Command{
	Name:        "delete",
	ArgsUsage:   "[<id>]",
	Usage:       "deletes an event by id and all its associated index entries",
	Description: "takes an id either as an argument or reads a stream of ids from stdin and deletes them from the currently open eventstore.",
	Action: func(ctx context.Context, c *cli.Command) error {
		hasError := false
		for line, err := range getStdinLinesOrFirstArgument(c) {
			if err != nil {
				return cli.Exit(err, 123)
			}
			id, err := nostr.IDFromHex(line)
			if err != nil {
				fmt.Fprintf(os.Stderr, "invalid id '%s': %s\n", line, err)
				hasError = true
				continue
			}

			if err := db.DeleteEvent(ctx, id); err != nil {
				fmt.Fprintf(os.Stderr, "error deleting '%s': %s\n", id.Hex(), err)
				hasError = true
			}
		}

		if hasError {
			return cli.Exit("", 123)
		}
		return nil
	},
}
