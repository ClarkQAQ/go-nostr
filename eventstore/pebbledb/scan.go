package pebbledb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"

	"fiatjaf.com/nostr"
	"github.com/cockroachdb/pebble/v2"
)

// Scan pages through event IDs in ascending order. A zero cursor starts a
// new scan. Each page reads its locator entries and bodies at one snapshot.
// When scanning synthetic data containing an all-zero ID, a first page of
// at least two events lets the cursor advance beyond that sentinel.
func (s *PebbleStore) Scan(ctx context.Context, after nostr.ID, limit int) (events []nostr.Event, next nostr.ID, done bool, err error) {
	if limit <= 0 {
		limit = 1000
	}
	snap, closeRead, err := s.readSnapshot(ctx)
	if err != nil {
		return nil, after, false, err
	}
	defer closeRead()
	it, err := snap.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: []byte{pfxLocator}, UpperBound: []byte{pfxLocator + 1}})
	if err != nil {
		return nil, after, false, err
	}
	defer it.Close()
	if after == (nostr.ID{}) {
		it.First()
	} else {
		start := locatorKey(after[:])
		if it.SeekGE(start) && bytes.Equal(it.Key(), start) {
			it.Next()
		}
	}
	q := newQuery(s, snap, ctx, nostr.Filter{})
	next = after
	events = make([]nostr.Event, 0, min(limit, 1000))
	for it.Valid() && len(events) < limit {
		if err := ctx.Err(); err != nil {
			return events, next, false, err
		}
		if len(it.Key()) != 1+idLen {
			return events, next, false, errors.New("pebbledb: invalid locator key")
		}
		id := nostr.ID(it.Key()[1:])
		loc, err := it.ValueAndErr()
		if err != nil {
			return events, next, false, err
		}
		if len(loc) != 16 {
			return events, next, false, errors.New("pebbledb: invalid locator value")
		}
		_, err = q.fetch(binary.BigEndian.Uint64(loc), id, nil, nostr.Filter{}, func(ev nostr.Event) bool {
			events = append(events, ev)
			return true
		})
		if err != nil {
			return events, next, false, err
		}
		next = id
		it.Next()
	}
	return events, next, !it.Valid() && it.Error() == nil, it.Error()
}
