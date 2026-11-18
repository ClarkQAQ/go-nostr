package pebbledb

import (
	"errors"
	"math"

	"github.com/cockroachdb/pebble/v2"
)

// Full UTC buckets use counters. Only partial hours visit individual keys.
// Half-open ranges make both boundary seconds exact, including MaxInt64.
func (q *query) countCounters() (int64, bool, error) {
	f := q.f
	if len(f.IDs) > 0 || len(f.Tags) > 0 || q.pattern != "" {
		return 0, false, nil
	}
	if len(f.Authors) > 0 {
		if f.Since > 0 || f.Until != 0 || len(f.Kinds) == 0 {
			return 0, false, nil
		}
		var total int64
		for _, a := range f.Authors {
			for _, k := range f.Kinds {
				if err := q.step(); err != nil {
					return 0, true, err
				}
				value, c, err := q.snap.Get(pkKindCounterKey(a[:], uint32(k)))
				if errors.Is(err, pebble.ErrNotFound) {
					continue
				}
				if err != nil {
					return 0, true, err
				}
				if len(value) != 8 {
					c.Close()
					return 0, true, errors.New("pebbledb: invalid author counter")
				}
				total += dec64(value)
				if err := c.Close(); err != nil {
					return 0, true, err
				}
			}
		}
		return total, true, nil
	}
	end := q.hi + 1
	if q.hi == math.MaxInt64 {
		// Nothing can be stored beyond MaxInt64. Rounding the open end to
		// midnight avoids probing two imaginary partial buckets.
		end = ((end + secondsPerDay - 1) / secondsPerDay) * secondsPerDay
	}
	n, err := q.countRange(q.lo, end, secondsPerDay)
	return n, true, err
}

func (q *query) countRange(lo, end, unit uint64) (int64, error) {
	if lo >= end {
		return 0, nil
	}
	if unit == 1 {
		return q.sumBuckets(lo, end, 1)
	}
	first := (lo + unit - 1) / unit
	stop := end / unit
	next := uint64(secondsPerHour)
	if unit == secondsPerHour {
		next = 1
	}
	if first >= stop {
		return q.countRange(lo, end, next)
	}
	n, err := q.sumBuckets(first, stop, unit)
	if err != nil {
		return 0, err
	}
	left, err := q.countRange(lo, first*unit, next)
	if err != nil {
		return 0, err
	}
	right, err := q.countRange(stop*unit, end, next)
	if err != nil {
		return 0, err
	}
	return n + left + right, nil
}

func (q *query) sumBuckets(start, end, unit uint64) (int64, error) {
	sum := func(p []byte) (int64, error) {
		if err := q.step(); err != nil {
			return 0, err
		}
		lo, hi := bucketBounds(p, start, end-1)
		it, err := q.snap.NewIterWithContext(q.ctx, &pebble.IterOptions{LowerBound: lo, UpperBound: hi})
		if err != nil {
			return 0, err
		}
		defer it.Close()
		var total int64
		ok := it.First()
		for ok {
			if unit == 1 {
				total++
			} else {
				value, err := it.ValueAndErr()
				if err != nil {
					return 0, err
				}
				if len(value) != 8 {
					return 0, errors.New("pebbledb: invalid rollup counter")
				}
				total += dec64(value)
			}
			ok = it.Next()
			if ok {
				if err := q.step(); err != nil {
					return 0, err
				}
			}
		}
		return total, it.Error()
	}
	if len(q.f.Kinds) == 0 {
		switch unit {
		case secondsPerDay:
			return sum(dayCounterPrefix())
		case secondsPerHour:
			return sum(hourCounterPrefix())
		default:
			return sum(timePrefix())
		}
	}
	var total int64
	for _, kind := range q.f.Kinds {
		var p []byte
		switch unit {
		case secondsPerDay:
			p = kindDayCounterPrefix(uint32(kind))
		case secondsPerHour:
			p = kindHourCounterPrefix(uint32(kind))
		default:
			p = kindPrefix(uint32(kind))
		}
		n, err := sum(p)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}
