// Command capacity measures the Pebble event store on reproducible relay workloads.
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"fiatjaf.com/nostr/eventstore/pebbledb"
	"golang.org/x/sync/errgroup"
)

type config struct {
	dir, backend, durability, corpusPath      string
	realPath, track, phase, manifest, classes string
	rounds                                    int
	bodies                                    []string
	events, workers, samples, cacheMiB        int
}

// Historical results use this label for the current Pebble backend.
const reportBackend = "v3"

func (c config) open() (*pebbledb.PebbleStore, error) {
	o := pebbledb.DefaultOptions(c.dir)
	o.CacheSize = int64(c.cacheMiB) << 20
	o.SyncMode = c.durability
	o.MaxScanKeys = 8*c.events + 100_000
	return pebbledb.Open(o)
}

func (c config) event(i int) nostr.Event {
	n := uint64(i)
	// Most writes are recent. Every eleventh event arrives up to a year late.
	ts := int64(1_710_000_000 + i/5)
	if i%11 == 0 {
		ts -= int64((n * 2654435761) % (365 * 86400))
	}
	var pk nostr.PubKey
	binary.BigEndian.PutUint64(pk[:], (n*6364136223846793005+1)%100_003)
	body := "relay note " + strconv.FormatUint(n, 16)
	if i%3 == 0 {
		body += " 世界"
	}
	if i%4096 == 0 {
		body += " " + rareMarker
	}
	if len(c.bodies) > 0 {
		body += "\n" + c.bodies[i%len(c.bodies)]
	}
	ev := nostr.Event{PubKey: pk, Kind: 1, CreatedAt: nostr.Timestamp(ts), Content: body,
		Tags: nostr.Tags{{"t", strconv.Itoa(i % 251)}}}
	ev.SetID()
	return ev
}

func report(name string, d []time.Duration) {
	if len(d) == 0 {
		return
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	percentile := func(p int) time.Duration { return d[((len(d)-1)*p+99)/100].Round(time.Microsecond) }
	fmt.Printf("%s samples=%d p50=%v p95=%v p99=%v\n", name, len(d), percentile(50), percentile(95), percentile(99))
}

func runQuery(ctx context.Context, s eventstore.Store, f nostr.Filter) (int, error) {
	got := 0
	var prior nostr.Event
	for ev, err := range s.QueryEvents(ctx, f, 1000) {
		if err != nil {
			return got, err
		}
		if got > 0 && (ev.CreatedAt > prior.CreatedAt || (ev.CreatedAt == prior.CreatedAt && bytes.Compare(ev.ID[:], prior.ID[:]) >= 0)) {
			return got, fmt.Errorf("unordered result at %d", got)
		}
		got++
		prior = ev
	}
	return got, nil
}

func (c config) seed(ctx context.Context, s *pebbledb.PebbleStore) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, ctx := errgroup.WithContext(ctx)
	var seq, completed atomic.Int64
	var sampleMu sync.Mutex
	var writes, mixed []time.Duration
	var maxBacklog, maxBytes atomic.Int64
	stop := make(chan struct{})
	var readers sync.WaitGroup
	var readErr error
	readers.Go(func() {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-t.C:
			}
			m := s.Stats()
			maxBacklog.Store(max(maxBacklog.Load(), m.PendingDocs))
			maxBytes.Store(max(maxBytes.Load(), m.PendingBytes))
			t0 := time.Now()
			_, err := runQuery(ctx, s, nostr.Filter{Limit: 20})
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					readErr = err
					cancel()
				}
				return
			}
			if len(mixed) < 8192 {
				mixed = append(mixed, time.Since(t0))
			}
		}
	})
	stride := max(1, c.events/8192)
	start := time.Now()
	for range c.workers {
		group.Go(func() error {
			for {
				i := int(seq.Add(1) - 1)
				if i >= c.events {
					return nil
				}
				ev := c.event(i)
				t0 := time.Now()
				if err := s.SaveEvent(ctx, ev); err != nil {
					return err
				}
				if i%stride == 0 {
					d := time.Since(t0)
					sampleMu.Lock()
					writes = append(writes, d)
					sampleMu.Unlock()
				}
				if n := completed.Add(1); n%1_000_000 == 0 {
					fmt.Printf("stored=%d elapsed=%s\n", n, time.Since(start).Round(time.Second))
				}
			}
		})
	}
	err := group.Wait()
	close(stop)
	readers.Wait()
	if readErr != nil {
		return fmt.Errorf("concurrent feed: %w", readErr)
	}
	if err != nil {
		return err
	}
	elapsed := time.Since(start)
	fmt.Printf("ingest events=%d elapsed=%v events/s=%.0f sampled_max_pending_docs=%d sampled_max_pending_bytes=%d\n",
		completed.Load(), elapsed.Round(time.Millisecond), float64(c.events)/elapsed.Seconds(), maxBacklog.Load(), maxBytes.Load())
	report("unique-save", writes)
	report("feed-during-ingest", mixed)
	return nil
}

func (c config) run() error {
	if c.backend != "pebbledb" && c.backend != reportBackend {
		return fmt.Errorf("unsupported -backend %q: use pebbledb or its v3 alias", c.backend)
	}
	if c.realPath != "" {
		return c.runReal()
	}
	if c.events < 1 || c.events > (int(^uint(0)>>1)-100_000)/8 || c.workers < 1 || c.samples < 1 || c.cacheMiB < 1 || c.dir == "" {
		return fmt.Errorf("specify a fresh -dir and positive numeric flags")
	}
	if entries, err := os.ReadDir(c.dir); err == nil && len(entries) != 0 {
		return fmt.Errorf("capacity requires an empty directory: %s", c.dir)
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	if c.corpusPath != "" {
		f, err := os.Open(c.corpusPath)
		if err != nil {
			return err
		}
		sample, err := readCorpus(f, c.events)
		closeErr := f.Close()
		if err != nil {
			return fmt.Errorf("corpus %s: %w", c.corpusPath, err)
		}
		if closeErr != nil {
			return closeErr
		}
		c.bodies = sample.bodies
		fmt.Printf("corpus=%s usable=%d content_bytes=%d skipped_oversize=%d skipped_marker=%d\n",
			c.corpusPath, len(c.bodies), sample.bytes, sample.oversize, sample.conflicts)
	}
	ctx := context.Background()
	s, err := c.open()
	if err != nil {
		return err
	}
	opened := true
	defer func() {
		if opened {
			_ = s.Close()
		}
	}()
	fmt.Printf("backend=%s events=%d writers=%d sync=%s cache_MiB=%d\n", reportBackend, c.events, c.workers, c.durability, c.cacheMiB)
	if err := c.seed(ctx, s); err != nil {
		return err
	}

	var dup, repl []time.Duration
	for i := 0; i < c.samples; i++ {
		ev := c.event(i % c.events)
		start := time.Now()
		if err := s.SaveEvent(ctx, ev); err == nil {
			return fmt.Errorf("duplicate save of %s succeeded", ev.ID.Hex())
		} else if !errors.Is(err, eventstore.ErrDupEvent) {
			return err
		}
		dup = append(dup, time.Since(start))
		ev.Kind = 30001
		ev.Tags = nostr.Tags{{"d", "capacity-profile"}}
		ev.CreatedAt = nostr.Timestamp(100 + i)
		ev.PubKey = nostr.PubKey{}
		ev.SetID()
		start = time.Now()
		if _, err := s.ReplaceEvent(ctx, ev); err != nil {
			return err
		}
		repl = append(repl, time.Since(start))
	}
	report("duplicate-save", dup)
	report("replace-one-coordinate", repl)
	t0 := time.Now()
	if err := s.Compact(); err != nil {
		return err
	}
	metrics := s.Metrics()
	total := metrics.Total()
	size := metrics.DiskSpaceUsage()
	fmt.Printf("compact=%v disk_bytes=%d disk_bytes/event=%.1f pebble_write_amp=%.2f\n",
		time.Since(t0).Round(time.Millisecond), size, float64(size)/float64(c.events), total.WriteAmp())
	fmt.Printf("live_sst_bytes=%d live_sst_bytes/event=%.1f wal_bytes=%d retired_sst_bytes=%d\n",
		metrics.Table.Local.LiveSize, float64(metrics.Table.Local.LiveSize)/float64(c.events),
		metrics.WAL.PhysicalSize+metrics.WAL.ObsoletePhysicalSize, metrics.Table.Local.ObsoleteSize+metrics.Table.Local.ZombieSize)
	if err := s.Close(); err != nil {
		return err
	}
	opened = false

	// Each series starts with a fresh Pebble block cache; the OS page cache is retained.
	type workload struct {
		name  string
		f     nostr.Filter
		count bool
		want  int
	}
	rare := (c.events-1)/4096 + 1
	cases := []workload{
		{"latest", nostr.Filter{Limit: 1}, false, 1},
		{"missing", nostr.Filter{Search: missingMarker, Limit: 20}, false, 0},
		{"rare", nostr.Filter{Search: "uncommonneedle", Kinds: []nostr.Kind{1}, Limit: 20}, false, min(20, rare)},
		{"frequent", nostr.Filter{Search: "relay", Limit: 20}, false, min(c.events+1, 20)},
		{"short", nostr.Filter{Search: "el", Limit: 20}, false, min(c.events+1, 20)},
		{"count-rare", nostr.Filter{Search: "uncommonneedle", Kinds: []nostr.Kind{1}}, true, rare},
		{"count-kind", nostr.Filter{Kinds: []nostr.Kind{1}}, true, c.events},
	}
	for _, w := range cases {
		t0 = time.Now()
		s, err = c.open()
		if err != nil {
			return err
		}
		opened = true
		reopen := time.Since(t0)
		before := s.Stats()
		var warm []time.Duration
		for i := 0; i <= c.samples; i++ {
			t0 = time.Now()
			var got int
			if w.count {
				var n int64
				n, err = s.CountEvents(ctx, w.f)
				got = int(n)
			} else {
				got, err = runQuery(ctx, s, w.f)
			}
			elapsed := time.Since(t0)
			if err != nil {
				return fmt.Errorf("%s: %w", w.name, err)
			}
			if got != w.want {
				return fmt.Errorf("%s: got %d, want %d", w.name, got, w.want)
			}
			if i == 0 {
				fmt.Printf("%s reopen=%v first=%v matches=%d\n", w.name, reopen.Round(time.Microsecond), elapsed.Round(time.Microsecond), got)
			} else {
				warm = append(warm, elapsed)
			}
		}
		report(w.name+"-warm", warm)
		after := s.Stats()
		fmt.Printf("%s body_reads/op=%.1f scan_work/op=%.1f\n", w.name, float64(after.EventsLoaded-before.EventsLoaded)/float64(c.samples+1), float64(after.KeysScanned-before.KeysScanned)/float64(c.samples+1))
		if err := s.Close(); err != nil {
			return err
		}
		opened = false
	}
	return nil
}

func main() {
	var c config
	flag.StringVar(&c.dir, "dir", "", "fresh database directory")
	flag.StringVar(&c.corpusPath, "corpus", "", "optional JSONL with a string content field; compatible rows repeat in order")
	flag.StringVar(&c.backend, "backend", "pebbledb", "pebbledb (alias: v3)")
	flag.StringVar(&c.durability, "sync", "commit", "commit, interval, or none")
	flag.IntVar(&c.events, "events", 1_000_000, "number of distinct events")
	flag.IntVar(&c.workers, "writers", 32, "concurrent writers")
	flag.IntVar(&c.samples, "samples", 20, "measured samples per read workload")
	flag.IntVar(&c.cacheMiB, "cache-mib", 128, "Pebble block cache MiB")
	flag.StringVar(&c.realPath, "real", "", "original Nostr events in JSONL, replayed with SaveEvent")
	flag.StringVar(&c.track, "track", "common", "common (historical encoding limits) or full")
	flag.StringVar(&c.phase, "phase", "all", "real replay: oracle, ingest, verify, query, space, or all")
	flag.StringVar(&c.manifest, "oracle", "", "real replay oracle JSON produced with -phase oracle")
	flag.IntVar(&c.rounds, "rounds", 3, "fresh-cache query rounds per workload")
	flag.StringVar(&c.classes, "classes", "", "optional comma-separated real query classes, including count- and mixed-4")
	flag.Parse()
	if err := c.run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
