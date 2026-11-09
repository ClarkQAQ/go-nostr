package internal

import (
	"errors"
	"sync/atomic"
	"time"
)

var ErrClosed = errors.New("store is closed")

// CloseGuard keeps a store's lmdb environments and mmaps alive while operations still use them.
//
// A read-write lock can't do this: a query holds its read transaction for as long as the caller
// iterates, callers commonly make nested store calls from inside that loop, and a nested RLock
// blocks behind a pending Lock from Close, deadlocking shutdown. Here nested calls fail fast
// with ErrClosed instead, letting the outer operation finish.
type CloseGuard struct {
	closed   atomic.Bool
	inflight atomic.Int64
}

// Enter registers an operation, returning false if the store is closed.
// Every successful Enter must be paired with Exit.
func (g *CloseGuard) Enter() bool {
	g.inflight.Add(1)
	if g.closed.Load() {
		g.inflight.Add(-1)
		return false
	}
	return true
}

func (g *CloseGuard) Exit() {
	g.inflight.Add(-1)
}

// CloseAndWait makes subsequent Enter calls fail and blocks until in-flight operations exit.
// It returns false if the guard was already closed.
func (g *CloseGuard) CloseAndWait() bool {
	if g.closed.Swap(true) {
		return false
	}
	for g.inflight.Load() > 0 {
		time.Sleep(time.Millisecond)
	}
	return true
}
