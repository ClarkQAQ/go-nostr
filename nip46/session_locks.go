package nip46

import "sync"

type sessionLock struct {
	mu    sync.Mutex
	users int
}

// activeSessionLocks serializes requests that share a replay window.
// The signer's mutex guards the map and each entry's user count.
type activeSessionLocks[K comparable] map[K]*sessionLock

func (locks *activeSessionLocks[K]) lock(mu *sync.Mutex, key K) func() {
	mu.Lock()
	if *locks == nil {
		*locks = make(activeSessionLocks[K])
	}
	entry := (*locks)[key]
	if entry == nil {
		entry = &sessionLock{}
		(*locks)[key] = entry
	}
	entry.users++ // include callers that are still waiting for the session lock
	mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()

		mu.Lock()
		entry.users--
		if entry.users == 0 {
			delete(*locks, key)
		}
		mu.Unlock()
	}
}
