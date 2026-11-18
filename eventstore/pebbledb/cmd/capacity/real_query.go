package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"fiatjaf.com/nostr/eventstore"
	"golang.org/x/sync/errgroup"
)

func durationStats(times []time.Duration) map[string]any {
	if len(times) == 0 {
		return map[string]any{"n": 0}
	}
	slices.Sort(times)
	p := func(f float64) int64 { return times[int(math.Ceil(f*float64(len(times))))-1].Nanoseconds() }
	return map[string]any{"n": len(times), "p50_ns": p(.5), "p95_ns": p(.95), "p99_ns": p(.99)}
}

func checkReal(ctx context.Context, s eventstore.Store, w realCase, count bool) error {
	if count {
		n, err := s.CountEvents(ctx, w.Filter)
		if err != nil {
			return err
		}
		if n != w.Matches {
			return fmt.Errorf("count got %d, want %d", n, w.Matches)
		}
		return nil
	}
	i := 0
	for ev, err := range s.QueryEvents(ctx, w.Filter, w.Filter.Limit) {
		if err != nil {
			return err
		}
		if i >= len(w.Top) || w.Top[i] != (realRef{ev.CreatedAt, ev.ID}) {
			return fmt.Errorf("top result at %d is unexpected: %s at %d", i, ev.ID.Hex(), ev.CreatedAt)
		}
		i++
	}
	if i != len(w.Top) {
		return fmt.Errorf("returned %d, want %d", i, len(w.Top))
	}
	return nil
}

func (c config) querySeries(w realCase, count bool, round int) (result error) {
	t := time.Now()
	s, err := c.open()
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, s.Close()) }()
	reopen := time.Since(t)
	ctx := context.Background()
	t = time.Now()
	if err := checkReal(ctx, s, w, count); err != nil {
		return err
	}
	first := time.Since(t)
	name := w.Name
	if count {
		name = "count-" + name
	}
	emitResult("first", c, map[string]any{"class": name, "round": round, "reopen_ns": reopen.Nanoseconds(), "first_ns": first.Nanoseconds(), "oracle_matches": w.Matches})
	before := s.Stats()
	ds := make([]time.Duration, 0, c.samples)
	for range c.samples {
		t = time.Now()
		if err := checkReal(ctx, s, w, count); err != nil {
			return err
		}
		ds = append(ds, time.Since(t))
	}
	after := s.Stats()
	emitResult("warm", c, map[string]any{"class": name, "round": round, "timings": durationStats(ds), "body_reads": after.EventsLoaded - before.EventsLoaded, "work": after.KeysScanned - before.KeysScanned, "peak_rss": residentPeak()})
	return nil
}

func (c config) mixedReal(cases []realCase, round int) (result error) {
	if c.samples == 0 {
		return nil
	}
	s, err := c.open()
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, s.Close()) }()
	for _, w := range cases {
		if err := checkReal(context.Background(), s, w, false); err != nil {
			return err
		}
	}
	g, ctx := errgroup.WithContext(context.Background())
	var lock sync.Mutex
	var durations []time.Duration
	for worker := range min(4, c.samples) {
		g.Go(func() error {
			for j := worker; j < c.samples; j += 4 {
				w := cases[j%len(cases)]
				t := time.Now()
				if err := checkReal(ctx, s, w, false); err != nil {
					return err
				}
				d := time.Since(t)
				lock.Lock()
				durations = append(durations, d)
				lock.Unlock()
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	emitResult("warm", c, map[string]any{"class": "mixed-4", "round": round, "timings": durationStats(durations), "peak_rss": residentPeak()})
	return nil
}

func (c config) queryReal(o *realOracle) error {
	selected := map[string]bool{}
	if c.classes != "" {
		for _, name := range strings.Split(c.classes, ",") {
			selected[name] = true
		}
	}
	include := func(name string) bool { return len(selected) == 0 || selected[name] }
	found := make(map[string]bool)
	for round := 1; round <= c.rounds; round++ {
		for _, w := range o.Cases {
			if include(w.Name) {
				found[w.Name] = true
				if err := c.querySeries(w, false, round); err != nil {
					return fmt.Errorf("%s: %w", w.Name, err)
				}
			}
			if w.Count && include("count-"+w.Name) {
				found["count-"+w.Name] = true
				if err := c.querySeries(w, true, round); err != nil {
					return fmt.Errorf("count-%s: %w", w.Name, err)
				}
			}
		}
		if include("mixed-4") {
			found["mixed-4"] = true
			if err := c.mixedReal(o.Cases, round); err != nil {
				return err
			}
		}
	}
	for name := range selected {
		if !found[name] {
			return fmt.Errorf("unknown query class %q", name)
		}
	}
	return nil
}
