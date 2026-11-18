package pebbledb

import (
	"context"
	"encoding/binary"
	"errors"
	"io"

	"github.com/cockroachdb/pebble/v2"
)

func readLargeChunk(r pebble.Reader, d largeDescriptor, ord int) ([]byte, io.Closer, error) {
	key := binary.BigEndian.AppendUint32(d.key('B'), uint32(ord))
	raw, c, err := r.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil, errLargeData
	}
	if err != nil {
		return nil, nil, err
	}
	if len(raw) != min(largeChunkBytes, int(d.size)-ord*largeChunkBytes) {
		c.Close()
		return nil, nil, errLargeData
	}
	return raw, c, nil
}

func matchLargeAt(ctx context.Context, r pebble.Reader, d largeDescriptor, start int, pattern string, step func() error) (bool, error) {
	for pos := 0; pos < len(pattern); {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if step != nil {
			if err := step(); err != nil {
				return false, err
			}
		}
		raw, c, err := readLargeChunk(r, d, (start+pos)/largeChunkBytes)
		if err != nil {
			return false, err
		}
		raw = raw[(start+pos)%largeChunkBytes:]
		for _, b := range raw[:min(len(raw), len(pattern)-pos)] {
			if segmentFold(b) != pattern[pos] {
				return false, c.Close()
			}
			pos++
		}
		if err = c.Close(); err != nil {
			return false, err
		}
	}
	return true, nil
}

// Two forward reads track the ends of the rolling window. An exact
// comparison on a hash hit makes collisions harmless to query results.
func windowContains(ctx context.Context, r pebble.Reader, d largeDescriptor, pattern string, step func() error) (bool, error) {
	const prime = uint64(16777619)
	power, want := uint64(1), uint64(0)
	for i := range len(pattern) {
		if i%largeChunkBytes == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		power *= prime
		want = want*prime + uint64(pattern[i]) + 1
	}
	var trailing []byte
	var closer io.Closer
	defer func() {
		if closer != nil {
			closer.Close()
		}
	}()
	var hash uint64
	pos := 0
	err := visitLarge(ctx, r, d, func(raw []byte) error {
		if step != nil {
			if err := step(); err != nil {
				return err
			}
		}
		for _, b := range raw {
			hash = hash*prime + uint64(segmentFold(b)) + 1
			out := pos - len(pattern)
			if out >= 0 {
				if out%largeChunkBytes == 0 {
					if step != nil {
						if err := step(); err != nil {
							return err
						}
					}
					if closer != nil {
						err := closer.Close()
						closer = nil
						if err != nil {
							return err
						}
					}
					block, c, err := readLargeChunk(r, d, out/largeChunkBytes)
					if err != nil {
						return err
					}
					trailing, closer = block, c
				}
				hash -= power * (uint64(segmentFold(trailing[out%largeChunkBytes])) + 1)
			}
			pos++
			if pos >= len(pattern) && hash == want {
				ok, err := matchLargeAt(ctx, r, d, pos-len(pattern), pattern, step)
				if err != nil {
					return err
				}
				if ok {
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
