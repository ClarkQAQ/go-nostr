package pebbledb

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func fixtureBody(size int, tail string) string {
	var b strings.Builder
	b.Grow(size)
	block := strings.Repeat("a", min(largeChunkBytes, size))
	for b.Len() < size-len(tail) {
		b.WriteString(block[:min(len(block), size-len(tail)-b.Len())])
	}
	b.WriteString(tail)
	return b.String()
}

func requireLargeResults(t *testing.T, s *PebbleStore, f nostr.Filter, want ...nostr.Event) {
	t.Helper()
	count, err := s.CountEvents(t.Context(), f)
	require.NoError(t, err)
	require.EqualValues(t, len(want), count)
	var i int
	for e, err := range s.QueryEvents(t.Context(), f, 100) {
		require.NoError(t, err)
		require.Less(t, i, len(want))
		require.Equal(t, want[i].ID, e.ID)
		require.True(t, want[i].Content == e.Content, "incomplete event body")
		i++
	}
	require.Equal(t, len(want), i)
}

func countLargeKeys(t *testing.T, s *PebbleStore, p byte) int {
	t.Helper()
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte{p}, UpperBound: []byte{p + 1}})
	require.NoError(t, err)
	defer it.Close()
	var n int
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	require.NoError(t, it.Error())
	return n
}

func TestLargeBodyLifecycle(t *testing.T) {
	ctx := t.Context()
	opts := DefaultOptions(t.TempDir())
	opts.SyncMode = SyncModeNone
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	// Exactly 65,535 stays inline; the next byte creates a manifest.
	for i, n := range []int{65535, 65536} {
		ev := nostr.Event{ID: nostr.ID{byte(i + 1)}, Kind: 1, Content: fixtureBody(n, "z")}
		require.NoError(t, s.SaveEvent(ctx, ev))
		requireLargeResults(t, s, nostr.Filter{IDs: []nostr.ID{ev.ID}}, ev)
		require.Equal(t, i, countLargeKeys(t, s, 'B'))
		require.NoError(t, s.DeleteEvent(ctx, ev.ID))
	}
	content := strings.Repeat("a", largeChunkBytes-1) + "Z\x00世" + strings.Repeat("b", largeChunkBytes-5) + "界bEND"
	ev := nostr.Event{ID: nostr.ID{5}, CreatedAt: 10, Kind: 30023, Tags: nostr.Tags{{"d", "a"}, {"p", "x"}}, Content: content}
	s.maintenance <- struct{}{}
	holding := true
	defer func() {
		if holding {
			<-s.maintenance
		}
	}()
	require.NoError(t, s.SaveEvent(ctx, ev))
	require.Zero(t, countLargeKeys(t, s, 'b'))
	require.Equal(t, 3, countLargeKeys(t, s, 'B'))
	require.ErrorIs(t, s.SaveEvent(ctx, ev), eventstore.ErrDupEvent)
	require.Equal(t, 3, countLargeKeys(t, s, 'B'))
	for pass := range 2 {
		if pass == 1 {
			<-s.maintenance
			holding = false
			require.NoError(t, s.FlushIndex(ctx))
		}
		for _, p := range []string{"aZ\x00世", "\x00", "世", "B界B", "BEND", strings.Repeat("a", largeChunkBytes-1) + "z\x00世"} {
			requireLargeResults(t, s, nostr.Filter{Search: p}, ev)
		}
		requireLargeResults(t, s, nostr.Filter{Search: "xEND"})
		requireLargeResults(t, s, nostr.Filter{Search: "Z\x00世", Tags: nostr.TagMap{"p": {"x"}}}, ev)
		page, _, done, err := s.Scan(ctx, nostr.ID{}, 5)
		require.NoError(t, err)
		require.True(t, done)
		require.Len(t, page, 1)
		require.True(t, page[0].Content == content)
	}
	stale := ev
	stale.CreatedAt--
	stale.ID = nostr.ID{8}
	rejected, err := s.ReplaceEvent(ctx, stale)
	require.NoError(t, err)
	require.Empty(t, rejected)
	require.Equal(t, 3, countLargeKeys(t, s, 'B'))
	require.Zero(t, countLargeKeys(t, s, 'b'))
	before := s.db.NewSnapshot()
	defer before.Close()
	replacement := ev
	replacement.ID = nostr.ID{7}
	replacement.CreatedAt++
	replacement.Content = "updated"
	deleted, err := s.ReplaceEvent(ctx, replacement)
	require.NoError(t, err)
	require.Len(t, deleted, 1)
	require.True(t, deleted[0].Content == content)
	require.Zero(t, countLargeKeys(t, s, 'B'))
	requireLargeResults(t, s, nostr.Filter{Search: "updated"}, replacement)
	requireLargeResults(t, s, nostr.Filter{Search: "aZ\x00世"})
	q := newQuery(s, before, ctx, nostr.Filter{Search: "aZ\x00世"})
	var old []nostr.Event
	require.NoError(t, q.walk(true, func(event nostr.Event) bool {
		old = append(old, event)
		return true
	}))
	require.Len(t, old, 1)
	require.True(t, old[0].Content == content)
}

func TestIndependentLargeAdmission(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	opts.MaxPendingBytes = 256
	opts.IndexInterval = time.Hour
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	s.maintenance <- struct{}{}
	held := true
	defer func() {
		if held {
			<-s.maintenance
		}
	}()
	ctx, cancel := context.WithCancel(t.Context())
	ev := nostr.Event{ID: nostr.ID{3}, Content: fixtureBody(largeChunkBytes+3, "XYZ")}
	done := make(chan error, 1)
	go func() { done <- s.SaveEvent(ctx, ev) }()
	require.Eventually(t, func() bool { return countLargeKeys(t, s, 'L') == 1 }, 5*time.Second, time.Millisecond)
	cancel() // publication already committed; the ACK waits for the index.
	select {
	case e := <-done:
		t.Fatalf("early ACK: %v", e)
	default:
	}
	requireLargeResults(t, s, nostr.Filter{Search: "aXyz"}, ev)
	require.NoError(t, s.SaveEvent(t.Context(), nostr.Event{ID: nostr.ID{4}, Content: "normal"}))
	require.EqualValues(t, 6, s.Stats().PendingBytes)
	waitCtx, stop := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer stop()
	require.ErrorIs(t, s.SaveEvent(waitCtx, nostr.Event{ID: nostr.ID{9}, Content: ev.Content}), context.DeadlineExceeded)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	<-s.done
	<-s.maintenance
	held = false
	require.NoError(t, <-done)
	require.NoError(t, <-closed)
	s2, err := Open(opts)
	require.NoError(t, err)
	defer s2.Close()
	require.Zero(t, countLargeKeys(t, s2, 'L'))
	requireLargeResults(t, s2, nostr.Filter{Search: "aXYZ"}, ev)
}

func TestLargeStreamingOracle(t *testing.T) {
	s := openQueryTestStore(t, 100000)
	rng := rand.New(rand.NewPCG(51, 71))
	raw := make([]byte, 3*largeChunkBytes+151)
	for i := range raw {
		raw[i] = byte(rng.IntN(256))
	}
	body := string(raw)
	ev := nostr.Event{ID: nostr.ID{11}, Kind: 1, Content: body}
	require.NoError(t, s.SaveEvent(t.Context(), ev))
	snap := s.db.NewSnapshot()
	defer snap.Close()
	stored, closer, err := snap.Get(bodyKey(0, ev.ID[:]))
	require.NoError(t, err)
	_, d, err := splitStoredBody(stored)
	require.NoError(t, err)
	require.NoError(t, closer.Close())
	patterns := []string{body, body[:len(body)-1] + "!", body[13 : len(body)-27], body[largeChunkBytes-2 : largeChunkBytes+7], strings.Repeat("x", largeChunkBytes+5)}
	for range 50 {
		i := rng.IntN(len(body))
		n := rng.IntN(len(body) - i + 1)
		patterns = append(patterns, body[i:i+n])
	}
	for _, p := range patterns {
		want := strings.Contains(foldASCII(body), foldASCII(p))
		got, err := largeContains(t.Context(), snap, d, foldASCII(p), nil)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err = largeContains(t.Context(), snap, d, "not-present", func() error { return ErrScanBudgetExceeded })
	require.ErrorIs(t, err, ErrScanBudgetExceeded)
	require.NoError(t, s.FlushIndex(t.Context()))
	requireLargeResults(t, s, nostr.Filter{Search: body[largeChunkBytes-7 : largeChunkBytes+17]}, ev)
	requireLargeResults(t, s, nostr.Filter{Search: body[1:17] + body[largeChunkBytes:largeChunkBytes+16]})
}

func TestLargeLimit(t *testing.T) {
	opts := DefaultOptions(t.TempDir())
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	require.ErrorContains(t, s.SaveEvent(t.Context(), nostr.Event{Content: fixtureBody(opts.MaxContentBytes+1, "")}), "configured maximum")
	require.Zero(t, countLargeKeys(t, s, 'b'))
	require.Zero(t, countLargeKeys(t, s, 'B'))
	ev := nostr.Event{ID: nostr.ID{7}, Content: fixtureBody(largeChunkBytes+1, "tail")}
	require.NoError(t, s.SaveEvent(t.Context(), ev))
	require.NoError(t, s.Close())
	opts.MaxContentBytes = largeChunkBytes
	reopened, err := Open(opts)
	require.NoError(t, err)
	defer reopened.Close()
	requireLargeResults(t, reopened, nostr.Filter{Search: "TAIL"}, ev)
	require.ErrorContains(t, reopened.SaveEvent(t.Context(), ev), "configured maximum")
	opts.Dir = t.TempDir()
	opts.MaxContentBytes = maxContentBytes + 1
	_, err = Open(opts)
	require.ErrorContains(t, err, "invalid store options")
}

// Opt in to the physical boundary workload; it writes a 256 MiB event and
// materializes a second copy for the public QueryEvents result.
func TestLarge256MiBBoundary(t *testing.T) {
	if os.Getenv("PEBBLEDB3_TEST_256M") != "1" {
		t.Skip("set PEBBLEDB3_TEST_256M=1 for the 256 MiB storage run")
	}
	opts := DefaultOptions(t.TempDir())
	opts.MaxContentBytes = 256 << 20
	opts.SyncMode = SyncModeInterval
	s, err := Open(opts)
	require.NoError(t, err)
	defer s.Close()
	ev := nostr.Event{ID: nostr.ID{9}, Kind: 1, Content: fixtureBody(opts.MaxContentBytes, "Full-Size-Needle")}
	require.NoError(t, s.SaveEvent(t.Context(), ev))
	require.Zero(t, countLargeKeys(t, s, 'L'))
	require.Equal(t, 4096, countLargeKeys(t, s, 'B'))
	requireLargeResults(t, s, nostr.Filter{Search: "full-size-needle"}, ev)
	require.NoError(t, s.DeleteEvent(t.Context(), ev.ID))
	require.Zero(t, countLargeKeys(t, s, 'B'))
}

func TestLargeCrashRecovery(t *testing.T) {
	if mode := os.Getenv("PEBBLEDB3_LARGE_CRASH"); mode != "" {
		opts := DefaultOptions(os.Getenv("PEBBLEDB3_LARGE_DIR"))
		opts.MaxPendingBytes = 100
		s, err := Open(opts)
		require.NoError(t, err)
		body := fixtureBody(largeChunkBytes+10, "needle")
		if mode == "stage" {
			_, err = s.stageLarge(t.Context(), body)
			require.NoError(t, err)
		} else {
			s.maintenance <- struct{}{}
			go func() { _ = s.SaveEvent(context.Background(), nostr.Event{ID: nostr.ID{2}, Content: body}) }()
			require.Eventually(t, func() bool { return countLargeKeys(t, s, 'L') == 1 }, time.Second*5, time.Millisecond)
		}
		// Pebble readers may see a batch before its WAL sync returns.
		// Exercise recovery from a fully durable staging/publication boundary.
		require.NoError(t, s.db.LogData(nil, pebble.Sync))
		os.Exit(crashExitCode)
	}
	for _, mode := range []string{"stage", "published"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLargeCrashRecovery$")
			cmd.Env = append(os.Environ(), "PEBBLEDB3_LARGE_CRASH="+mode, "PEBBLEDB3_LARGE_DIR="+dir)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.True(t, errors.As(err, &exit), "%s", out)
			require.Equal(t, crashExitCode, exit.ExitCode(), "%s", out)
			opts := DefaultOptions(dir)
			opts.MaxPendingBytes = 100
			s, err := Open(opts)
			require.NoError(t, err)
			defer s.Close()
			require.Zero(t, countLargeKeys(t, s, 'b'))
			if mode == "stage" {
				require.Zero(t, countLargeKeys(t, s, 'B'))
				requireLargeResults(t, s, nostr.Filter{Search: "needle"})
			} else {
				ev := nostr.Event{ID: nostr.ID{2}, Content: fixtureBody(largeChunkBytes+10, "needle")}
				requireLargeResults(t, s, nostr.Filter{Search: "needle"}, ev)
				require.NoError(t, s.SaveEvent(t.Context(), nostr.Event{ID: nostr.ID{3}, Content: fixtureBody(largeChunkBytes+12, "second")}))
				require.Zero(t, countLargeKeys(t, s, 'L'))
			}
		})
	}
}
