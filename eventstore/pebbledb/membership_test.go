package pebbledb

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"os/exec"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func guardEvent(n byte) nostr.Event {
	return nostr.Event{ID: nostr.ID{n}, Kind: 1, CreatedAt: 10}
}

func logKey(rev uint64) []byte { return binary.BigEndian.AppendUint64([]byte{'F'}, rev) }

// Model a long history of removed revisions without creating half a million
// bodies. Revision 1 is an actual event; the remaining history is deleted.
func fillGuardTail(t *testing.T, s *PebbleStore, last uint64) {
	t.Helper()
	require.NoError(t, s.SaveEvent(t.Context(), guardEvent(1)))
	row := make([]byte, 8*(last-1))
	for offset := 0; offset < len(row); offset += 8 {
		binary.BigEndian.PutUint64(row[offset:], uint64(offset)*0x9e3779b97f4a7c15)
	}
	b := s.db.NewBatch()
	defer b.Close()
	require.NoError(t, b.Set(logKey(last), row, nil))
	require.NoError(t, b.Set([]byte{pfxRevision}, binary.BigEndian.AppendUint64(nil, last), nil))
	require.NoError(t, b.Commit(pebble.Sync))
}

func TestMembershipCheckpointAndCrash(t *testing.T) {
	if dir := os.Getenv("PEBBLEDB3_GUARD_CRASH"); dir != "" {
		s, err := OpenDir(dir)
		require.NoError(t, err)
		require.EqualValues(t, membershipInterval-1, s.membership.covered)
		require.NoError(t, s.SaveEvent(context.Background(), guardEvent(2)))
		require.EqualValues(t, membershipInterval, s.membership.base)
		require.NoError(t, s.SaveEvent(context.Background(), guardEvent(3)))
		os.Exit(crashExitCode)
	}
	opts := DefaultOptions(t.TempDir())
	s, err := Open(opts)
	require.NoError(t, err)
	fillGuardTail(t, s, membershipInterval-1)
	require.NoError(t, s.Close())
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMembershipCheckpointAndCrash$")
	cmd.Env = append(os.Environ(), "PEBBLEDB3_GUARD_CRASH="+opts.Dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", output)
	require.Equal(t, crashExitCode, exit.ExitCode(), "%s", output)
	reopened, err := Open(opts)
	require.NoError(t, err)
	defer reopened.Close()
	require.EqualValues(t, membershipInterval, reopened.membership.base)
	require.EqualValues(t, membershipInterval+1, reopened.membership.covered)
	_, _, err = reopened.db.Get(logKey(1))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	_, _, err = reopened.db.Get(logKey(membershipInterval - 1))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	for i := byte(1); i <= 3; i++ {
		ev := guardEvent(i)
		require.True(t, reopened.membership.maybe(membershipDigest(ev.ID)))
		before := locatorRevision(t, reopened, ev.ID)
		require.ErrorIs(t, reopened.SaveEvent(t.Context(), ev), eventstore.ErrDupEvent)
		require.Equal(t, before, locatorRevision(t, reopened, ev.ID))
	}
	ev := guardEvent(2)
	require.NoError(t, reopened.DeleteEvent(t.Context(), ev.ID))
	require.True(t, reopened.membership.maybe(membershipDigest(ev.ID)))
	require.NoError(t, reopened.SaveEvent(t.Context(), ev))
	require.EqualValues(t, membershipInterval+2, locatorRevision(t, reopened, ev.ID))
}

func TestMembershipFallsBack(t *testing.T) {
	for _, mode := range []string{"missing-checkpoint", "missing-first", "missing-tail", "bad-length", "bad-checksum", "legacy", "bad-revision"} {
		t.Run(mode, func(t *testing.T) {
			s, opts := mutationTestStore(t)
			for _, n := range []byte{1, 2, 3} {
				require.NoError(t, s.SaveEvent(t.Context(), guardEvent(n)))
			}
			var err error
			switch mode {
			case "missing-checkpoint":
				err = s.db.Delete([]byte{'F'}, pebble.Sync)
			case "missing-first":
				err = s.db.Delete(logKey(1), pebble.Sync)
			case "missing-tail":
				err = s.db.Delete(logKey(3), pebble.Sync)
			case "bad-length":
				err = s.db.Set(logKey(2), []byte{1}, pebble.Sync)
			case "bad-checksum":
				err = s.db.Set([]byte{'F'}, append([]byte(membershipVersion), make([]byte, 12)...), pebble.Sync)
			case "legacy":
				err = s.db.DeleteRange([]byte{'F'}, []byte{'G'}, pebble.Sync)
			case "bad-revision":
				err = s.db.Set([]byte{pfxRevision}, []byte{1}, pebble.Sync)
			}
			require.NoError(t, err)
			require.NoError(t, s.Close())
			s, err = Open(opts)
			require.NoError(t, err)
			defer s.Close()
			require.Nil(t, s.membership.bits)
			if mode == "bad-revision" {
				require.Error(t, s.SaveEvent(t.Context(), guardEvent(2)))
				return
			}
			require.ErrorIs(t, s.SaveEvent(t.Context(), guardEvent(2)), eventstore.ErrDupEvent)
			require.EqualValues(t, 2, locatorRevision(t, s, guardEvent(2).ID))
			require.NoError(t, s.SaveEvent(t.Context(), guardEvent(4)))
			require.EqualValues(t, 4, locatorRevision(t, s, guardEvent(4).ID))
		})
	}
}

func TestMembershipSameGroupRollback(t *testing.T) {
	s, opts := mutationTestStore(t)
	a, b := guardEvent(1), guardEvent(2)
	w := mutationWriter{store: s, loaded: true, revision: math.MaxUint64 - 1}
	_, err := w.commit([]*mutationRequest{preparedMutation(t, s, saveEvent, a), preparedMutation(t, s, saveEvent, b)})
	require.Error(t, err)
	require.True(t, s.membership.maybe(membershipDigest(a.ID))) // harmless in-memory false positive
	require.Zero(t, s.membership.covered)
	_, _, err = s.db.Get(logKey(1))
	require.True(t, errors.Is(err, pebble.ErrNotFound))
	w = mutationWriter{store: s}
	_, err = w.commit([]*mutationRequest{preparedMutation(t, s, saveEvent, a), preparedMutation(t, s, saveEvent, a), preparedMutation(t, s, deleteEvent, a), preparedMutation(t, s, saveEvent, a)})
	require.NoError(t, err)
	require.EqualValues(t, 2, locatorRevision(t, s, a.ID))
	require.NoError(t, s.Close())
	s, err = Open(opts)
	require.NoError(t, err)
	defer s.Close()
	require.True(t, s.membership.maybe(membershipDigest(a.ID)))
	require.EqualValues(t, 2, s.membership.covered)
	require.ErrorIs(t, s.SaveEvent(t.Context(), a), eventstore.ErrDupEvent)
	require.EqualValues(t, 2, locatorRevision(t, s, a.ID))
}
