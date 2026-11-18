package main

import (
	"path/filepath"
	"testing"

	"fiatjaf.com/nostr/eventstore/pebbledb"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

func TestPebbleCommandClosesOnError(t *testing.T) {
	for _, command := range [][]string{{"query", "{"}, {"save", "--file", filepath.Join(t.TempDir(), "missing.jsonl")}} {
		t.Run(command[0], func(t *testing.T) {
			dir := t.TempDir()
			args := append([]string{"eventstore", "-t", "pebbledb", "-d", dir}, command...)
			err := run(t.Context(), args)
			var exit cli.ExitCoder
			require.ErrorAs(t, err, &exit)
			require.Equal(t, 123, exit.ExitCode())

			store, err := pebbledb.OpenDir(dir)
			require.NoError(t, err)
			require.NoError(t, store.Close())
		})
	}
}
