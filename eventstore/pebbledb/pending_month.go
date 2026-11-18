package pebbledb

import "math"

// earliest bounds the first seek in a month. In a mutation group it records
// the earliest inserted timestamp, or MaxUint64 for a group containing deletes only.
type pendingMonth struct {
	docs, bytes int64
	earliest    uint64
}

func (g *mutationGroup) notePending(ts uint64, docs, bytes int64) {
	if g.pending == nil {
		g.pending = make(map[uint64]pendingMonth)
	}
	month := searchMonth(ts)
	delta, ok := g.pending[month]
	if !ok {
		delta.earliest = math.MaxUint64
	}
	if docs > 0 {
		delta.earliest = min(delta.earliest, ts)
	}
	delta.docs += docs
	delta.bytes += bytes
	g.pending[month] = delta
}

// Called at startup or with pendingMu held, after the Pebble batch committed.
func (s *PebbleStore) applyPendingMonth(month uint64, delta pendingMonth) {
	m, ok := s.pendingMonths[month]
	if ok {
		m.earliest = min(m.earliest, delta.earliest)
	} else {
		m.earliest = delta.earliest
	}
	m.docs += delta.docs
	m.bytes += delta.bytes
	if m.docs == 0 {
		delete(s.pendingMonths, month)
	} else {
		s.pendingMonths[month] = m
	}
	s.pendingDocs += delta.docs
	s.pendingBytes += delta.bytes
	if month == s.selectedMonth {
		s.concurrentMin = min(s.concurrentMin, delta.earliest)
	}
}

func (s *PebbleStore) commitPending(changes map[uint64]pendingMonth) {
	if len(changes) == 0 {
		return
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	for month, delta := range changes {
		s.applyPendingMonth(month, delta)
		if delta.docs < 0 || delta.bytes < 0 {
			s.notifySpace()
		}
	}
	if s.pendingDocs >= int64(s.opts.SegmentDocs) || s.pendingBytes >= s.opts.SegmentBytes {
		s.wakeIndexer()
	}
}

// The maintenance worker rotates through months with durable pending rows.
// Under backpressure it may seal a partial month even before the idle timer.
func (s *PebbleStore) pickPendingMonth(allowTail bool) (uint64, bool) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	allowTail = allowTail || s.spaceChanged != nil
	first, next := uint64(math.MaxUint64), uint64(math.MaxUint64)
	for month, m := range s.pendingMonths {
		if !allowTail && m.docs < int64(s.opts.SegmentDocs) && m.bytes < s.opts.SegmentBytes {
			continue
		}
		first = min(first, month)
		if month > s.selectedMonth {
			next = min(next, month)
		}
	}
	if next == math.MaxUint64 {
		next = first
	}
	if next == math.MaxUint64 {
		return 0, false
	}
	s.selectedMonth = next
	s.concurrentMin = math.MaxUint64
	return s.pendingMonths[next].earliest, true
}

func (s *PebbleStore) finishPendingMonth(month, through uint64, docs, bytes int64) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	m := s.pendingMonths[month]
	m.docs -= docs
	m.bytes -= bytes
	if m.docs == 0 {
		delete(s.pendingMonths, month)
	} else {
		// A late write may have committed behind the builder's snapshot.
		// The next seek must include it, and any ties at the last timestamp.
		m.earliest = min(through, s.concurrentMin)
		s.pendingMonths[month] = m
	}
	s.pendingDocs -= docs
	s.pendingBytes -= bytes
	s.notifySpace()
}
