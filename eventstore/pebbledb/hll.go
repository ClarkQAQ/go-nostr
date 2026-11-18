package pebbledb

import (
	"context"
	"errors"
	"fmt"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nip45"
	"fiatjaf.com/nostr/nip45/hyperloglog"
	"github.com/cockroachdb/pebble/v2"
)

// CountEventsHLL reads the eligible filter's NIP-45 sketches at one snapshot.
// When a sketch is absent, it counts distinct matching authors exactly.
func (s *PebbleStore) CountEventsHLL(ctx context.Context, f nostr.Filter, offset int) (int64, *hyperloglog.HyperLogLog, error) {
	tag, v, ok := nip45.HyperLogLogFilterTag(f)
	if !ok {
		return 0, nil, ErrHLLNotEligible
	}
	if offset < 0 || offset > 24 {
		return 0, nil, fmt.Errorf("pebbledb: invalid HLL offset %d", offset)
	}
	snap, closeRead, err := s.readSnapshot(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer closeRead()
	s.stats.counts.Add(1)
	ref, isHex := hexDecode32(v)
	// The NIP-45 write path indexes canonical lowercase hex references.
	// A differently cased tag remains a distinct exact tag predicate.
	if isHex && nostr.IsValid32ByteHex(v) {
		h := hyperloglog.New(offset)
		complete := true
		for _, kind := range f.Kinds {
			if err := ctx.Err(); err != nil {
				return 0, nil, err
			}
			value, c, err := snap.Get(hllKey(tag[0], uint32(kind), ref))
			if errors.Is(err, pebble.ErrNotFound) {
				complete = false
				break
			}
			if err != nil {
				return 0, nil, err
			}
			if len(value) != 257 || value[0] != hllDense {
				c.Close()
				return 0, nil, errors.New("pebbledb: invalid HLL sketch")
			}
			h.MergeRegisters(value[1:])
			if err := c.Close(); err != nil {
				return 0, nil, err
			}
		}
		if complete {
			return int64(h.Count()), h, nil
		}
	}
	q := newQuery(s, snap, ctx, f)
	q.authorsOnly = true
	defer q.record()
	seen := make(map[nostr.PubKey]struct{})
	err = q.walk(true, func(ev nostr.Event) bool {
		seen[ev.PubKey] = struct{}{}
		return true
	})
	if err != nil {
		return 0, nil, err
	}
	return int64(len(seen)), nil, nil
}
