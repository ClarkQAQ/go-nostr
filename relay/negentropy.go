package relay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nip77/negentropy"
	"fiatjaf.com/nostr/nip77/negentropy/storage/vector"
)

type NegentropySession struct {
	neg       *negentropy.Negentropy
	mu        sync.Mutex
	timer     *time.Timer
	deadline  time.Time
	onTimeout func()
	release   func()
}

const negentropyIdleTimeout = 2 * time.Minute

func (s *NegentropySession) reconcile(message string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.release == nil {
		return "", errors.New("CLOSED")
	}
	return s.neg.Reconcile(message)
}

func (s *NegentropySession) postponeClose() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.release == nil {
		return
	}
	s.deadline = time.Now().Add(negentropyIdleTimeout)
	if s.timer == nil {
		s.timer = time.AfterFunc(negentropyIdleTimeout, s.expire)
	} else {
		s.timer.Reset(negentropyIdleTimeout)
	}
}

func (s *NegentropySession) expire() {
	s.mu.Lock()
	if s.timer == nil {
		s.mu.Unlock()
		return
	}
	if remaining := time.Until(s.deadline); remaining > 0 {
		s.timer.Reset(remaining)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.onTimeout()
}

func (s *NegentropySession) releaseSlot() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	if s.release != nil {
		s.release()
		s.release = nil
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
		for event, err := range rl.QueryStored(ctx, filter) {
			if err != nil {
				return nil, err
			}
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
