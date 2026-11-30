// Package lease is the lock of a registry entry that can leave the registry while a caller waits for it.
//
// A caller looks an entry up in a registry (under the lock of the registry), then locks the entry to work on it
// (under the lock of the entry): the registry lock is not held meanwhile, so that one slow piece of work does not
// stop the others. The entry may leave the registry between the two steps. [Acquire] handles that: it never
// returns a lock that was retired, it looks the entry up again.
package lease

import "sync"

// Lock is the lock of one entry. The zero value is an unlocked entry that is not retired.
type Lock struct {
	mu      sync.Mutex
	retired bool
}

// Retire marks the entry as gone, then runs onRetire under the lock of the entry. It waits for the caller that
// holds the lock, whose work is then complete when onRetire runs: it can close what that work built. Nobody gets
// the lock of a retired entry from [Acquire] afterwards. onRetire may be nil.
func (l *Lock) Retire(onRetire func()) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.retired = true

	if onRetire != nil {
		onRetire()
	}
}

// Unlock releases a lock that [Acquire] returned.
func (l *Lock) Unlock() { l.mu.Unlock() }

// tryLock locks l and reports whether the entry is still live; a retired entry is returned unlocked.
func (l *Lock) tryLock() bool {
	l.mu.Lock()

	if l.retired {
		l.mu.Unlock()

		return false
	}

	return true
}

// Acquire looks an entry up with lookup and locks it. When the entry was retired between the lookup and the
// lock, it looks up again, so the caller gets the entry that replaced it, or the error of the lookup when there
// is none. The caller calls [Lock.Unlock] on the returned lock when its work is done.
func Acquire(lookup func() (*Lock, error)) (*Lock, error) {
	for {
		lock, err := lookup()
		if err != nil {
			return nil, err
		}

		if lock.tryLock() {
			return lock, nil
		}
	}
}
