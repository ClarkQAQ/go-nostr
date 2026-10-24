package khatru

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nip77/negentropy"
	"fiatjaf.com/nostr/nip77/negentropy/storage/vector"
)

type NegentropySession struct {
	neg           *negentropy.Negentropy
	postponeClose func()
	release       func()
	releaseOnce   sync.Once
}

func (s *NegentropySession) releaseSlot() {
	if s.release != nil {
		s.releaseOnce.Do(s.release)
	}
}

// ipSemaphore bounds the number of concurrent negentropy sessions per client IP,
// across all of that IP's connections.
type ipSemaphore struct {
	mu    sync.Mutex
	limit int
	inuse map[string]int
}

func (s *ipSemaphore) acquire(ip string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inuse[ip] >= s.limit {
		return false
	}
	s.inuse[ip]++
	return true
}

func (s *ipSemaphore) release(ip string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := s.inuse[ip]; n > 1 {
		s.inuse[ip] = n - 1
	} else {
		delete(s.inuse, ip)
	}
}

// tryAcquireChan reserves a slot in a buffered-channel semaphore without blocking.
func tryAcquireChan(sem chan struct{}) bool {
	select {
	case sem <- struct{}{}:
		return true
	default:
		return false
	}
}

// releaseChan frees a slot in a buffered-channel semaphore without blocking.
func releaseChan(sem chan struct{}) {
	select {
	case <-sem:
	default:
	}
}

func (rl *Relay) startNegentropySession(ctx context.Context, filter nostr.Filter) (*vector.Vector, error) {
	if filter.LimitZero {
		return nil, fmt.Errorf("invalid limit 0")
	}

	ctx = SetNegentropy(ctx)

	if nil != rl.OnRequest {
		if reject, msg := rl.OnRequest(ctx, filter); reject {
			return nil, errors.New(nostr.NormalizeOKMessage(msg, "blocked"))
		}
	}

	// fetch events and add them to a negentropy Vector store
	vec := vector.New()
	if nil != rl.QueryStored {
		for event := range rl.QueryStored(ctx, filter) {
			vec.Insert(event.CreatedAt, event.ID)
		}
	}
	vec.Seal()

	return vec, nil
}

var negentropySessionKey = struct{}{}

func IsNegentropySession(ctx context.Context) bool {
	return ctx.Value(negentropySessionKey) != nil
}

func SetNegentropy(ctx context.Context) context.Context {
	return context.WithValue(ctx, negentropySessionKey, struct{}{})
}
