package pebbledb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"

	"fiatjaf.com/nostr"
	"github.com/cockroachdb/pebble/v2"
)

// Scan walks the store in id order and returns at most limit events whose id
// sorts after the cursor. It returns the cursor to continue from and whether
// the walk reached the end.
//
// This is a full-table read for maintenance work - rebalancing virtual shards
// between store nodes and rebuilding derived state from scratch. The serving
// path never calls it: QueryEvents answers every read that a client makes.
func (s *PebbleStore) Scan(ctx context.Context, after nostr.ID, limit int) (events []nostr.Event, next nostr.ID, done bool, err error) {
	if limit <= 0 {
		limit = 1000
	}
	bounds := &pebble.IterOptions{
		LowerBound: []byte{pfxLocator},
		UpperBound: []byte{pfxLocator + 1},
	}
	iter, err := s.db.NewIter(bounds)
	if err != nil {
		return nil, after, false, err
	}
	defer iter.Close()

	start := locatorKey(after[:])
	if after == (nostr.ID{}) {
		iter.First()
	} else if iter.SeekGE(start) && bytes.Equal(iter.Key(), start) {
		iter.Next()
	}

	events = make([]nostr.Event, 0, limit)
	for ; iter.Valid() && len(events) < limit; iter.Next() {
		if err := ctx.Err(); err != nil {
			return events, next, false, err
		}
		key := iter.Key()
		if len(key) != 1+idLen || key[0] != pfxLocator {
			break
		}
		var id nostr.ID
		copy(id[:], key[1:])
		ts := binary.BigEndian.Uint64(iter.Value())
		event, err := s.loadBody(ts, id)
		if err != nil {
			return events, next, false, err
		}
		if event == nil {
			continue
		}
		events = append(events, *event)
		next = id
	}
	if err := iter.Error(); err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return events, next, false, err
	}
	return events, next, !iter.Valid(), nil
}
