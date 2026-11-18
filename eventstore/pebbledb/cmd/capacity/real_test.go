package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

func TestOriginalReplayAndOracle(t *testing.T) {
	dir := t.TempDir()
	c := config{dir: filepath.Join(dir, "db"), backend: "pebbledb", durability: "none", track: "common", phase: "oracle",
		realPath: filepath.Join(dir, "events.jsonl"), manifest: filepath.Join(dir, "oracle.json"), events: 100, workers: 2, cacheMiB: 8, rounds: 1, samples: 2}
	var rows []nostr.Event
	for i, body := range []string{"NOSTR Y é ⚡ 的", "Bitcoin and NOSTR, É", strings.Repeat("a", 65_536)} {
		ev := nostr.Event{Kind: 1, CreatedAt: 99, Content: body, Tags: nostr.Tags{{"t", "nostr"}}}
		ev.PubKey[0] = byte(i)
		ev.Sig[0] = byte(i + 1)
		ev.SetID()
		rows = append(rows, ev)
	}
	var raw bytes.Buffer
	for _, ev := range append(rows, rows[0]) {
		require.NoError(t, json.NewEncoder(&raw).Encode(ev))
	}
	require.NoError(t, os.WriteFile(c.realPath, raw.Bytes(), 0600))
	require.NoError(t, c.run())
	o, err := c.loadOracle()
	require.NoError(t, err)
	require.Equal(t, 4, o.Input.Rows)
	require.Equal(t, 3, o.Input.Accepted)
	require.Equal(t, 2, o.Unique)
	require.Equal(t, int64(1), o.Cases[4].Matches) // É and é stay distinct.
	require.Equal(t, int64(2), o.Cases[7].Matches)
	require.Equal(t, int64(1), o.Cases[len(o.Cases)-1].Matches)
	first, second := rows[0].ID, rows[1].ID
	if bytes.Compare(first[:], second[:]) < 0 {
		first, second = second, first
	}
	require.Equal(t, []realRef{{99, first}, {99, second}}, o.Cases[0].Top)
	c.backend = "v3"
	c.phase = "ingest"
	require.NoError(t, c.run())
	require.NoError(t, c.verifyReal(o))
	c.classes = "two-eacute,tag-search,count-hard-hex,mixed-4"
	require.NoError(t, c.queryReal(o))
	c.phase = "query"
	c.dir = filepath.Join(dir, "absent")
	require.Error(t, c.runReal())

	c.track = "full"
	require.NoError(t, c.createOracle())
	o, err = c.loadOracle()
	require.NoError(t, err)
	require.Equal(t, 4, o.Input.Accepted)
	require.Equal(t, 3, o.Unique)
	require.Equal(t, int64(1), o.Cases[12].Matches) // aaaaaaaaa

	c.backend = "v2"
	c.phase = "oracle"
	c.manifest = filepath.Join(dir, "unsupported.json")
	require.ErrorContains(t, c.run(), "unsupported -backend")
	require.NoFileExists(t, c.manifest)
}
