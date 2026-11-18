package main

import (
	"context"
	"fmt"
	"os"

	"fiatjaf.com/nostr"
	"github.com/mailru/easyjson"
	"github.com/urfave/cli/v3"
)

var query = &cli.Command{
	Name:        "query",
	ArgsUsage:   "[<filter-json>]",
	Usage:       "queries an eventstore for events, takes a filter as argument",
	Description: "applies the filter to the currently open eventstore, returning up to 10 million events.\n takes either a filter as an argument or reads a stream of filters from stdin.",
	Action: func(ctx context.Context, c *cli.Command) error {
		hasError := false
		for line, err := range getStdinLinesOrFirstArgument(c) {
			if err != nil {
				return cli.Exit(err, 123)
			}
			filter := nostr.Filter{}
			if err := easyjson.Unmarshal([]byte(line), &filter); err != nil {
				fmt.Fprintf(os.Stderr, "invalid filter '%s': %s\n", line, err)
				hasError = true
				continue
			}

			if err := doQuery(ctx, filter, 10_000_000); err != nil {
				fmt.Fprintf(os.Stderr, "failed to query '%s': %s\n", filter, err)
				hasError = true
			}
		}

		if hasError {
			return cli.Exit("", 123)
		}
		return nil
	},
}

func doQuery(ctx context.Context, filter nostr.Filter, maxLimit int) error {
	for evt, err := range db.QueryEvents(ctx, filter, maxLimit) {
		if err != nil {
			return err
		}
		fmt.Println(evt)
	}
	return nil
}
