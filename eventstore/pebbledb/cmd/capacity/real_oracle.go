package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"fiatjaf.com/nostr"
)

type realRef struct {
	TS nostr.Timestamp
	ID nostr.ID
}
type realCase struct {
	Name    string
	Filter  nostr.Filter
	Count   bool
	Matches int64
	Top     []realRef
}

type realOracle struct {
	Version int
	Track   string
	Limit   int
	Input   realInput
	Unique  int
	Cases   []realCase
}

func realCases() []realCase {
	var cases []realCase
	add := func(name string, f nostr.Filter, count bool) {
		f.Limit = 20
		cases = append(cases, realCase{Name: name, Filter: f, Count: count})
	}
	add("feed", nostr.Filter{}, false)
	for _, x := range []struct {
		name, pattern string
		count         bool
	}{
		{"one-y", "y", false}, {"one-at", "@", false}, {"two-on", "on", false}, {"two-eacute", "é", false},
		{"unicode-lightning", "⚡", false}, {"unicode-cjk", "的", false}, {"nostr", "nostr", false}, {"bitcoin", "bitcoin", false},
		{"phrase", "hello world", false}, {"rare", "schnorr signatures", true}, {"absent", "__nostr-capacity-absent-f13d2__", false},
		{"hard-repeated", "aaaaaaaaa", true}, {"hard-hex", "abcdef", true},
	} {
		add(x.name, nostr.Filter{Search: x.pattern}, x.count)
	}
	add("kind-search", nostr.Filter{Kinds: []nostr.Kind{1}, Search: "nostr"}, false)
	add("tag-search", nostr.Filter{Tags: nostr.TagMap{"t": {"nostr"}}, Search: "bitcoin"}, false)
	return cases
}

func asciiLower(s string) string {
	for i := range len(s) {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] >= 'A' && b[j] <= 'Z' {
					b[j] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

func compareRef(a, b realRef) int {
	if a.TS > b.TS {
		return -1
	}
	if a.TS < b.TS {
		return 1
	}
	return bytes.Compare(b.ID[:], a.ID[:])
}

func (w *realCase) include(ev nostr.Event, folded string) {
	if !w.Filter.Matches(ev) || !strings.Contains(folded, w.Filter.Search) {
		return
	}
	w.Matches++
	ref := realRef{ev.CreatedAt, ev.ID}
	if len(w.Top) == w.Filter.Limit && compareRef(ref, w.Top[len(w.Top)-1]) >= 0 {
		return
	}
	pos, _ := slices.BinarySearchFunc(w.Top, ref, compareRef)
	w.Top = slices.Insert(w.Top, pos, ref)
	if len(w.Top) > w.Filter.Limit {
		w.Top = w.Top[:w.Filter.Limit]
	}
}

func (c config) createOracle() error {
	ref := realOracle{Version: 1, Track: c.track, Limit: c.events, Cases: realCases()}
	seen := make(map[nostr.ID]struct{}, min(c.events, 1_000_000))
	input, err := c.readReal(func(ev nostr.Event) error {
		if _, dup := seen[ev.ID]; dup {
			return nil
		}
		seen[ev.ID] = struct{}{}
		text := asciiLower(ev.Content)
		for i := range ref.Cases {
			ref.Cases[i].include(ev, text)
		}
		return nil
	})
	if err != nil {
		return err
	}
	ref.Input, ref.Unique = input, len(seen)
	raw, err := json.MarshalIndent(ref, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(c.manifest), ".oracle-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(raw)
	err = errors.Join(err, tmp.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), c.manifest); err != nil {
		return err
	}
	emitResult("oracle", c, map[string]any{"input": input, "unique": ref.Unique, "cases": len(ref.Cases)})
	return nil
}

func (c config) loadOracle() (*realOracle, error) {
	raw, err := os.ReadFile(c.manifest)
	if err != nil {
		return nil, err
	}
	var o realOracle
	if err = json.Unmarshal(raw, &o); err != nil {
		return nil, err
	}
	if o.Version != 1 || o.Track != c.track || o.Limit != c.events || len(o.Cases) != len(realCases()) || o.Unique < 1 || o.Input.Accepted < o.Unique {
		return nil, fmt.Errorf("oracle does not match track %s or row limit %d", c.track, c.events)
	}
	for i, want := range realCases() {
		w := o.Cases[i]
		if w.Name != want.Name || w.Count != want.Count || w.Filter.Limit != want.Filter.Limit ||
			!nostr.FilterEqual(w.Filter, want.Filter) || w.Matches < 0 ||
			int64(len(w.Top)) != min(int64(w.Filter.Limit), w.Matches) || !slices.IsSortedFunc(w.Top, compareRef) {
			return nil, fmt.Errorf("oracle contains an invalid workload for %q", want.Name)
		}
	}
	return &o, nil
}
