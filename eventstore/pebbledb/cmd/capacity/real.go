package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore"
	"fiatjaf.com/nostr/eventstore/pebbledb"
	"fiatjaf.com/nostr/eventstore/pebbledb/internal/pebblelog"
	"github.com/cockroachdb/pebble/v2"
	"golang.org/x/sync/errgroup"
)

type realInput struct {
	Rows, Accepted, Skipped int
	Digest                  string
}

func commonEvent(e nostr.Event) bool {
	// The common population must stay fixed as newer codecs gain support.
	if e.CreatedAt < 0 || len(e.Content) > math.MaxUint16 || len(e.Tags) > math.MaxUint16 {
		return false
	}
	for _, t := range e.Tags {
		if len(t) > math.MaxUint8 {
			return false
		}
		for _, s := range t {
			if len(s) > math.MaxUint16 {
				return false
			}
		}
	}
	return true
}

func (c config) readReal(consume func(nostr.Event) error) (realInput, error) {
	var stats realInput
	f, err := os.Open(c.realPath)
	if err != nil {
		return stats, err
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 256<<10)
	hash := sha256.New()
	for stats.Rows < c.events {
		line, err := reader.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return stats, err
		}
		hash.Write(line)
		if len(bytes.TrimSpace(line)) != 0 {
			stats.Rows++
			var ev nostr.Event
			if err := ev.UnmarshalJSON(line); err != nil {
				return stats, fmt.Errorf("input event %d: %w", stats.Rows, err)
			}
			if c.track == "common" && !commonEvent(ev) {
				stats.Skipped++
			} else {
				if err := consume(ev); err != nil {
					return stats, fmt.Errorf("input event %d: %w", stats.Rows, err)
				}
				stats.Accepted++
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	stats.Digest = hex.EncodeToString(hash.Sum(nil))
	if stats.Accepted == 0 {
		return stats, errors.New("no events selected")
	}
	return stats, nil
}

func emitResult(kind string, run config, values map[string]any) {
	values["metric"] = kind
	values["backend"] = reportBackend
	values["track"] = run.track
	values["sync"] = run.durability
	raw, _ := json.Marshal(values)
	fmt.Println(string(raw))
}

type sampledPeaks struct {
	Disk, Heap, RSS       uint64
	Pending, PendingBytes int64
}

func (p *sampledPeaks) observe(s *pebbledb.PebbleStore) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	p.Heap = max(p.Heap, ms.HeapAlloc)
	p.RSS = max(p.RSS, residentPeak())
	p.Disk = max(p.Disk, s.Metrics().DiskSpaceUsage())
	m := s.Stats()
	p.Pending = max(p.Pending, m.PendingDocs)
	p.PendingBytes = max(p.PendingBytes, m.PendingBytes)
}

func (c config) replay(s *pebbledb.PebbleStore) (realInput, time.Duration, []time.Duration, []time.Duration, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g, ctx := errgroup.WithContext(ctx)
	ch := make(chan nostr.Event, c.workers*4)
	var stats realInput
	var writes, mixed []time.Duration
	var mu sync.Mutex
	var completed atomic.Int64
	start := time.Now()
	g.Go(func() error {
		defer close(ch)
		var err error
		stats, err = c.readReal(func(ev nostr.Event) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case ch <- ev:
				return nil
			}
		})
		return err
	})
	var readErr error
	stopRead := make(chan struct{})
	var reader sync.WaitGroup
	reader.Go(func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		nextProgress := start.Add(15 * time.Second)
		for {
			select {
			case <-stopRead:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if now := time.Now(); !now.Before(nextProgress) {
				n := completed.Load()
				emitResult("progress", c, map[string]any{"acknowledged": n, "elapsed_s": now.Sub(start).Seconds()})
				nextProgress = now.Add(15 * time.Second)
			}
			t := time.Now()
			_, err := runQuery(ctx, s, nostr.Filter{Limit: 20})
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					readErr = err
					cancel()
				}
				return
			}
			mixed = append(mixed, time.Since(t))
		}
	})
	stride := max(1, c.events/8192)
	for range c.workers {
		g.Go(func() error {
			for ev := range ch {
				t := time.Now()
				if err := s.SaveEvent(ctx, ev); err != nil && !errors.Is(err, eventstore.ErrDupEvent) {
					return err
				}
				if n := completed.Add(1); n%int64(stride) == 0 {
					cost := time.Since(t)
					mu.Lock()
					writes = append(writes, cost)
					mu.Unlock()
				}
			}
			return nil
		})
	}
	err := g.Wait()
	elapsed := time.Since(start)
	close(stopRead)
	reader.Wait()
	if readErr != nil {
		return stats, elapsed, writes, mixed, readErr
	}
	return stats, elapsed, writes, mixed, err
}

func (c config) ingestReal(ref *realOracle) error {
	if entries, err := os.ReadDir(c.dir); err == nil && len(entries) > 0 {
		return errors.New("ingestion requires an empty directory")
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	s, err := c.open()
	if err != nil {
		return err
	}
	var peaks sampledPeaks
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-done:
				peaks.observe(s)
				return
			case <-t.C:
				peaks.observe(s)
			}
		}
	})
	start := time.Now()
	input, ack, writes, reads, err := c.replay(s)
	var drain, compact time.Duration
	if err == nil && input != ref.Input {
		err = fmt.Errorf("source differs from oracle: got %+v, want %+v", input, ref.Input)
	}
	if err == nil {
		err = s.FlushIndex(context.Background())
		drain = time.Since(start) - ack
	}
	if err == nil {
		emitResult("ingest", c, map[string]any{"input": input, "unique": ref.Unique, "ack_s": ack.Seconds(), "drain_s": drain.Seconds(), "ack_per_s": float64(input.Accepted) / ack.Seconds(), "sustained_per_s": float64(input.Accepted) / (ack + drain).Seconds(), "save": durationStats(writes), "feed_during_write": durationStats(reads)})
		t := time.Now()
		err = s.Compact()
		compact = time.Since(t)
	}
	close(done)
	wg.Wait()
	if err == nil {
		m := s.Metrics()
		total := m.Total()
		emitResult("space", c, map[string]any{"compact_s": compact.Seconds(), "live_sst": m.Table.Local.LiveSize, "sst_bytes_per_unique": float64(m.Table.Local.LiveSize) / float64(ref.Unique), "disk": m.DiskSpaceUsage(), "wal": m.WAL.PhysicalSize + m.WAL.ObsoletePhysicalSize, "retired_sst": m.Table.Local.ObsoleteSize + m.Table.Local.ZombieSize, "write_amp": total.WriteAmp(), "sampled_peak": peaks})
	}
	if err = errors.Join(err, s.Close()); err != nil {
		return err
	}
	return c.realPrefixSizes()
}

func (c config) realPrefixSizes() error {
	db, err := pebble.Open(c.dir, &pebble.Options{
		Logger:   pebblelog.Logger{},
		Merger:   pebbledb.CounterMerger,
		ReadOnly: true,
	})
	if err != nil {
		return err
	}
	defer db.Close()
	groups := make(map[string]uint64)
	it, err := db.NewIter(nil)
	if err != nil {
		return err
	}
	defer it.Close()
	for ok := it.First(); ok; {
		key := it.Key()
		if len(key) == 0 {
			return errors.New("empty database key")
		}
		p := key[0]
		if p == 255 {
			return errors.New("unbounded prefix in database")
		}
		next := []byte{p + 1}
		n, err := db.EstimateDiskUsage([]byte{p}, next)
		if err != nil {
			return err
		}
		groups[string([]byte{p})] = n
		ok = it.SeekGE(next)
	}
	if err := it.Error(); err != nil {
		return err
	}

	emitResult("prefix_estimated_bytes", c, map[string]any{"bytes": groups})
	return nil
}

func (c config) runReal() error {
	if c.corpusPath != "" || c.events < 1 || c.events > (math.MaxInt-100_000)/8 ||
		c.workers < 1 || c.workers > math.MaxInt/4 || c.cacheMiB < 1 || c.rounds < 1 || c.samples < 0 ||
		c.manifest == "" || (c.track != "common" && c.track != "full") {
		return errors.New("real replay requires -oracle, a valid track, and positive event/writer/round/cache limits")
	}
	emitResult("run", c, map[string]any{"phase": c.phase, "workers": c.workers, "cache_mib": c.cacheMiB,
		"input_limit": c.events, "rounds": c.rounds, "samples": c.samples, "gomaxprocs": runtime.GOMAXPROCS(0),
		"go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH})
	if c.phase == "oracle" {
		return c.createOracle()
	}
	if c.dir == "" {
		return errors.New("real replay requires -dir")
	}
	if c.phase == "query" || c.phase == "verify" || c.phase == "space" {
		if entries, err := os.ReadDir(c.dir); err != nil {
			return err
		} else if len(entries) == 0 {
			return errors.New("reading requires an existing database")
		}
	}
	ref, err := c.loadOracle()
	if err != nil {
		return err
	}
	switch c.phase {
	case "ingest":
		return c.ingestReal(ref)
	case "space":
		return c.realPrefixSizes()
	case "verify":
		return c.verifyReal(ref)
	case "query":
		return c.queryReal(ref)
	case "all":
		if err := c.ingestReal(ref); err != nil {
			return err
		}
		if err := c.verifyReal(ref); err != nil {
			return err
		}
		return c.queryReal(ref)
	default:
		return fmt.Errorf("invalid real phase %q", c.phase)
	}
}
