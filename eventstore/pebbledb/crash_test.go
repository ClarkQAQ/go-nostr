package pebbledb

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"github.com/stretchr/testify/require"
)

const crashExitCode = 73

func TestCrashRecovery(t *testing.T) {
	if phase := os.Getenv("PEBBLEDB3_CRASH_PHASE"); phase != "" {
		crashWriter(t, phase, os.Getenv("PEBBLEDB3_CRASH_DIRECTORY"))
		t.Fatal("child returned instead of crashing")
	}
	for _, phase := range []string{"pending", "sealed", "building"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			dir := t.TempDir()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashRecovery$")
			cmd.Env = append(os.Environ(), "PEBBLEDB3_CRASH_PHASE="+phase, "PEBBLEDB3_CRASH_DIRECTORY="+dir)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", output)
			require.Equal(t, crashExitCode, exit.ExitCode(), "%s", output)
			store, err := OpenDir(dir)
			require.NoError(t, err)
			defer store.Close()
			ev := crashEvent()
			revision := uint64(1)
			if phase != "pending" {
				revision = 2
			}
			for i := range 2 {
				if i > 0 {
					require.NoError(t, store.FlushIndex(ctx))
				}
				require.Equal(t, revision, locatorRevision(t, store, ev.ID))
				for _, filter := range []nostr.Filter{
					{Search: "Needle"}, {Search: "obsolete"}, {Authors: []nostr.PubKey{ev.PubKey}, Kinds: []nostr.Kind{ev.Kind}},
				} {
					var hits []nostr.Event
					for hit, err := range store.QueryEvents(ctx, filter, 10) {
						require.NoError(t, err)
						hits = append(hits, hit)
					}
					count, err := store.CountEvents(ctx, filter)
					require.NoError(t, err)
					if filter.Search == "obsolete" {
						require.Empty(t, hits)
						require.Zero(t, count)
					} else {
						require.Len(t, hits, 1, "pass=%d filter=%v stats=%+v", i, filter, store.Stats())
						require.Equal(t, ev.ID, hits[0].ID)
						require.Equal(t, ev.Content, hits[0].Content)
						require.EqualValues(t, 1, count)
					}
				}
			}
		})
	}
}

func crashEvent() nostr.Event {
	return nostr.Event{ID: nostr.ID{0x91}, Kind: 30023, PubKey: nostr.PubKey{8},
		CreatedAt: 1770000000, Tags: nostr.Tags{{"d", "recovery"}}, Content: "live needle"}
}

func crashWriter(t *testing.T, phase, dir string) {
	t.Helper()
	ctx := context.Background()
	o := DefaultOptions(dir)
	o.IndexInterval = time.Hour
	s, err := Open(o)
	require.NoError(t, err)
	s.maintenance <- struct{}{}
	ev := crashEvent()
	if phase != "pending" {
		old := ev
		old.Content = "obsolete"
		require.NoError(t, s.SaveEvent(ctx, old))
		<-s.maintenance
		require.NoError(t, s.FlushIndex(ctx))
		s.maintenance <- struct{}{}
		require.NoError(t, s.DeleteEvent(ctx, old.ID))
	}
	require.NoError(t, s.SaveEvent(ctx, ev))
	require.EqualValues(t, 1, s.Stats().PendingDocs)
	if phase == "building" {
		// The builder owns a read snapshot until it publishes. Keeping the
		// publication mutex locked pins a real in-flight build before commit.
		s.commitMu.Lock()
		<-s.maintenance
		go func() { _ = s.FlushIndex(ctx) }()
		require.Eventually(t, func() bool {
			return s.db.Metrics().Snapshots.Count > 0
		}, 5*time.Second, time.Millisecond)
	}
	os.Exit(crashExitCode)
}
