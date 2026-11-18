package pebbledb

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"fiatjaf.com/nostr"
	"github.com/cockroachdb/pebble/v2"
)

// The revision makes removing a frozen delta safe across delete and reinsert.
func deltaKey(ts uint64, id nostr.ID, rev uint64) []byte {
	key := make([]byte, 49)
	key[0] = 'D'
	binary.BigEndian.PutUint64(key[1:], ts)
	copy(key[9:], id[:])
	binary.BigEndian.PutUint64(key[41:], rev)
	return key
}

func (s *PebbleStore) recoverPending() error {
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'D'}, UpperBound: []byte{'E'}})
	if err != nil {
		return err
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		if len(it.Key()) != 49 {
			return errors.New("pebbledb: malformed delta key")
		}
		v, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		docs, size, err := deltaQueueWeight(v)
		if err != nil {
			return err
		}
		if docs != 0 {
			ts := binary.BigEndian.Uint64(it.Key()[1:9])
			s.applyPendingMonth(searchMonth(ts), pendingMonth{docs: docs, bytes: size, earliest: ts})
		}
	}
	return it.Error()
}

// notifySpace must hold pendingMu. Allocate a notification channel only while
// callers are actually waiting for the builder to free capacity.
func (s *PebbleStore) notifySpace() {
	if s.spaceChanged != nil {
		close(s.spaceChanged)
		s.spaceChanged = nil
	}
}

func (s *PebbleStore) wakeIndexer() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *PebbleStore) reservePending(ctx context.Context, size int64) (func(), error) {
	if size > s.opts.MaxPendingBytes {
		return nil, fmt.Errorf("pebbledb: %d content bytes exceed pending limit %d", size, s.opts.MaxPendingBytes)
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-s.done:
			return nil, ErrClosed
		default:
		}
		if s.syncErr != nil {
			return nil, s.syncErr
		}
		if size == 0 {
			return func() {}, nil
		}
		if s.pendingDocs+s.reservedDocs < int64(s.opts.MaxPendingDocs) &&
			size <= s.opts.MaxPendingBytes-s.pendingBytes-s.reservedBytes {
			s.reservedDocs++
			s.reservedBytes += size
			return func() {
				s.pendingMu.Lock()
				s.reservedDocs--
				s.reservedBytes -= size
				s.notifySpace()
				s.pendingMu.Unlock()
			}, nil
		}
		if s.indexErr != nil {
			return nil, s.indexErr
		}
		if s.spaceChanged == nil {
			s.spaceChanged = make(chan struct{})
		}
		ch := s.spaceChanged
		s.wakeIndexer()
		s.pendingMu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		case <-s.done:
		}
		s.pendingMu.Lock()
	}
}

func (s *PebbleStore) indexLoop(ctx context.Context) {
	t := time.NewTicker(s.opts.IndexInterval)
	defer t.Stop()
	s.wakeIndexer()
	for {
		allowTail := false
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-t.C:
			allowTail = true
		}
		if err := s.maintainIndex(ctx, false, allowTail); err != nil && ctx.Err() != nil {
			return
		}
	}
}

func (s *PebbleStore) maintainIndex(ctx context.Context, drain, allowTail bool) (err error) {
	select {
	case s.maintenance <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrClosed
	}
	defer func() {
		s.pendingMu.Lock()
		if ctx.Err() == nil {
			s.indexErr = err
			if err != nil {
				s.notifySpace()
			}
		}
		s.pendingMu.Unlock()
		<-s.maintenance
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-s.done:
			return ErrClosed
		default:
		}
		large, err := segmentGet(s.db, []byte{'L'})
		if err != nil {
			return err
		}
		if large != nil {
			if err := s.buildLargeDelta(ctx, large); err != nil {
				return err
			}
		}
		built, err := s.buildReadySegment(ctx, allowTail)
		if err != nil {
			return err
		}
		if built {
			if drain {
				continue
			}
			s.wakeIndexer()
			return nil
		}
		merged, err := s.mergeSegments(ctx)
		if err != nil {
			return err
		}
		if !drain {
			if merged {
				s.wakeIndexer()
			}
			return nil
		}
		if !merged {
			return nil
		}
	}
}

// FlushIndex publishes the outstanding searchable delta and drains eligible
// merges. Writes remain searchable while this maintenance runs.
func (s *PebbleStore) FlushIndex(ctx context.Context) error {
	if err := s.enter(); err != nil {
		return err
	}
	defer s.leave()
	return s.maintainIndex(ctx, true, true)
}
