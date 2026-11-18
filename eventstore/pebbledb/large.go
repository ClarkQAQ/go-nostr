package pebbledb

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/eventstore/codec/betterbinary"
	"github.com/cockroachdb/pebble/v2"
)

const (
	largeChunkBytes      = 64 << 10
	largeBodyVersion     = 1
	largeDescriptorBytes = 20
)

var errLargeData = errors.New("pebbledb: invalid chunked content")

// A different token for each save keeps staged/replaced chunks disjoint,
// even when an importer supplies the same event ID with different content.
type largeDescriptor struct {
	size  uint32
	token [16]byte
}

func (d largeDescriptor) appendTo(b []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, d.size)
	return append(b, d.token[:]...)
}

func decodeLarge(raw []byte) (largeDescriptor, error) {
	if len(raw) != largeDescriptorBytes {
		return largeDescriptor{}, errLargeData
	}
	d := largeDescriptor{size: binary.BigEndian.Uint32(raw), token: [16]byte(raw[4:])}
	if d.size <= betterbinary.MaxContentSize || d.size > maxContentBytes {
		return largeDescriptor{}, errLargeData
	}
	return d, nil
}

func (d largeDescriptor) key(prefix byte) []byte { return append([]byte{prefix}, d.token[:]...) }

// Body byte 8 is the betterbinary version. Version 1 carries an ordinary
// metadata record with empty content, followed by the chunk descriptor.
func splitStoredBody(raw []byte) (metadata []byte, d largeDescriptor, err error) {
	if len(raw) < 9 {
		return nil, d, errLargeData
	}
	switch raw[8] {
	case 0:
		return raw[8:], d, nil
	case largeBodyVersion:
		if len(raw) < 9+largeDescriptorBytes {
			return nil, d, errLargeData
		}
		end := len(raw) - largeDescriptorBytes
		d, err = decodeLarge(raw[end:])
		return raw[8:end], d, err
	default:
		return nil, d, errLargeData
	}
}

func marshalMutationBody(ev nostr.Event, d largeDescriptor) ([]byte, error) {
	if d.size != 0 {
		ev.Content = ""
	}
	size := 8 + betterbinary.Measure(ev)
	capacity := size
	if d.size != 0 {
		capacity += largeDescriptorBytes
	}
	raw := make([]byte, size, capacity)
	if err := betterbinary.Marshal(ev, raw[8:]); err != nil {
		return nil, err
	}
	if d.size != 0 {
		raw[8] = largeBodyVersion
		raw = d.appendTo(raw)
	}
	return raw, nil
}

// Delta bit 0 selects a chunk descriptor. Bit 1 marks the independent
// oversized admission lane. Its entries consume no ordinary queue capacity.
func setDelta(batch *pebble.Batch, key []byte, content string, d largeDescriptor, oversize bool) error {
	tag := byte(0)
	if oversize {
		tag = 2
	}
	if d.size != 0 {
		return batch.Set(key, d.appendTo([]byte{tag | 1}), nil)
	}
	op := batch.SetDeferred(len(key), 1+len(content))
	copy(op.Key, key)
	op.Value[0] = tag
	copy(op.Value[1:], content)
	return op.Finish()
}

func deltaContentSize(raw []byte) (int64, error) {
	if len(raw) < 1 || raw[0] > 3 {
		return 0, errLargeData
	}
	if raw[0]&1 == 0 {
		return int64(len(raw) - 1), nil
	}
	d, err := decodeLarge(raw[1:])
	return int64(d.size), err
}

func deltaQueueWeight(raw []byte) (docs, size int64, err error) {
	size, err = deltaContentSize(raw)
	if err != nil || raw[0]&2 != 0 {
		return 0, 0, err
	}
	return 1, size, nil
}

// Staged chunks and their marker may span multiple WAL records. A single
// final event batch removes the marker and publishes the body's descriptor.
func (s *PebbleStore) stageLarge(ctx context.Context, content string) (largeDescriptor, error) {
	d := largeDescriptor{size: uint32(len(content))}
	if _, err := rand.Read(d.token[:]); err != nil {
		return largeDescriptor{}, err
	}
	if err := s.db.Set(d.key('b'), nil, pebble.NoSync); err != nil {
		return d, err
	}
	key := d.key('B')
	var ord uint32
	for lo := 0; lo < len(content); {
		if err := ctx.Err(); err != nil {
			return d, err
		}
		select {
		case <-s.done:
			return d, ErrClosed
		default:
		}
		b := s.db.NewBatch()
		for end := min(lo+(1<<20), len(content)); lo < end; {
			hi := min(lo+largeChunkBytes, end)
			op := b.SetDeferred(len(key)+4, hi-lo)
			copy(op.Key, key)
			binary.BigEndian.PutUint32(op.Key[len(key):], ord)
			copy(op.Value, content[lo:hi])
			if err := op.Finish(); err != nil {
				b.Close()
				return d, err
			}
			ord++
			lo = hi
		}
		err := b.Commit(pebble.NoSync)
		b.Close()
		if err != nil {
			return d, err
		}
	}
	return d, nil
}

// Clean only still-owned staging data. A successfully published descriptor
// has already removed its staging marker in the same commit as its locator.
func (s *PebbleStore) discardLargeStage(d largeDescriptor) error {
	if d.size == 0 {
		return nil
	}
	marker := d.key('b')
	_, c, err := s.db.Get(marker)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := c.Close(); err != nil {
		return err
	}
	b := s.db.NewBatch()
	defer b.Close()
	prefix := d.key('B')
	if err := b.DeleteRange(prefix, prefixSuccessor(prefix), nil); err != nil {
		return err
	}
	if err := b.Delete(marker, nil); err != nil {
		return err
	}
	return b.Commit(s.writeOptions())
}

func (s *PebbleStore) recoverLargeStages() error {
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'b'}, UpperBound: []byte{'c'}})
	if err != nil {
		return err
	}
	defer it.Close()
	for valid := it.First(); valid; valid = it.Next() {
		if len(it.Key()) != 17 {
			return errLargeData
		}
		d := largeDescriptor{size: 1, token: [16]byte(it.Key()[1:])}
		if err := s.discardLargeStage(d); err != nil {
			return err
		}
	}
	return it.Error()
}

func visitLarge(ctx context.Context, r pebble.Reader, d largeDescriptor, visit func([]byte) error) error {
	prefix := d.key('B')
	it, err := r.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: prefix, UpperBound: prefixSuccessor(prefix)})
	if err != nil {
		return err
	}
	defer it.Close()
	left := int(d.size)
	var ord uint32
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := it.Key()
		if len(key) != 21 || binary.BigEndian.Uint32(key[17:]) != ord || left == 0 {
			return errLargeData
		}
		raw, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if len(raw) != min(left, largeChunkBytes) {
			return errLargeData
		}
		if err := visit(raw); err != nil {
			return err
		}
		left -= len(raw)
		ord++
	}
	if err := it.Error(); err != nil {
		return err
	}
	if left != 0 {
		return errLargeData
	}
	return nil
}

func visitDeltaContent(ctx context.Context, r pebble.Reader, _ searchRef, raw []byte, visit func([]byte) error) error {
	if _, err := deltaContentSize(raw); err != nil {
		return err
	}
	if raw[0]&1 == 0 {
		return visit(raw[1:])
	}
	d, err := decodeLarge(raw[1:])
	if err != nil {
		return err
	}
	return visitLarge(ctx, r, d, visit)
}

func materializeLarge(ctx context.Context, r pebble.Reader, d largeDescriptor) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var out strings.Builder
	out.Grow(int(d.size))
	err := visitLarge(ctx, r, d, func(chunk []byte) error {
		_, err := out.Write(chunk)
		return err
	})
	if err != nil {
		return "", err
	}
	return out.String(), nil
}

// The body verifier checks chunked candidates at the same snapshot. Only
// inline deltas can be cheaply pruned here without reading the chunks twice.
func pendingCandidate(raw []byte, pattern string) (bool, error) {
	size, err := deltaContentSize(raw)
	if err != nil || int64(len(pattern)) > size {
		return false, err
	}
	if raw[0]&1 != 0 {
		return true, nil
	}
	return containsFolded(string(raw[1:]), pattern), nil
}

var errPatternFound = errors.New("pebbledb: substring found")

// Small patterns use a bounded KMP table. Larger patterns use a rolling
// window and confirm hash hits byte-for-byte before emitting any match.
func largeContains(ctx context.Context, r pebble.Reader, d largeDescriptor, pattern string, step func() error) (bool, error) {
	if len(pattern) == 0 {
		return true, nil
	}
	if len(pattern) > int(d.size) {
		return false, nil
	}
	if len(pattern) == int(d.size) {
		return matchLargeAt(ctx, r, d, 0, pattern, step)
	}
	if len(pattern) > largeChunkBytes {
		return windowContains(ctx, r, d, pattern, step)
	}
	failure := make([]uint32, len(pattern))
	for i, j := 1, 0; i < len(pattern); i++ {
		for j > 0 && pattern[i] != pattern[j] {
			j = int(failure[j-1])
		}
		if pattern[i] == pattern[j] {
			j++
		}
		failure[i] = uint32(j)
	}
	matched := 0
	err := visitLarge(ctx, r, d, func(raw []byte) error {
		if step != nil {
			if err := step(); err != nil {
				return err
			}
		}
		for _, value := range raw {
			b := segmentFold(value)
			for matched > 0 && pattern[matched] != b {
				matched = int(failure[matched-1])
			}
			if pattern[matched] == b {
				matched++
				if matched == len(pattern) {
					return errPatternFound
				}
			}
		}
		return nil
	})
	if errors.Is(err, errPatternFound) {
		return true, nil
	}
	return false, err
}

// Called while holding the oversized admission slot. Once a write commits,
// finish its index independently of the submitting caller's cancellation.
// The active store operation also keeps Pebble open during concurrent Close.
func (s *PebbleStore) finishLargeIndex(ctx context.Context) error {
	val, c, err := s.db.Get([]byte{'L'})
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	key := bytes.Clone(val)
	if err := c.Close(); err != nil {
		return err
	}
	if len(key) != 49 || key[0] != 'D' {
		return errLargeData
	}
	select {
	case s.maintenance <- struct{}{}:
		defer func() { <-s.maintenance }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.buildLargeDelta(ctx, key)
}

func (s *PebbleStore) admitLarge(ctx context.Context) (func(), error) {
	select {
	case s.largeLane <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.done:
		return nil, ErrClosed
	}
	release := func() { <-s.largeLane }
	if err := s.finishLargeIndex(ctx); err != nil {
		release()
		return nil, fmt.Errorf("pebbledb: finish previously committed large index: %w", err)
	}
	return release, nil
}

// A retry may have finished a previously committed delta during admission.
// Include the derived segment in the configured durability guarantee on ACK.
func (s *PebbleStore) syncLargeIndex() error {
	switch s.opts.SyncMode {
	case SyncModeCommit:
		if err := s.db.LogData(nil, pebble.Sync); err != nil {
			return fmt.Errorf("pebbledb: sync index after mutation committed: %w", err)
		}
	case SyncModeInterval:
		s.walDirty.Store(true)
	}
	return nil
}
