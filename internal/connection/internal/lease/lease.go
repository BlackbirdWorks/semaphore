// Package lease is the lock of a registry entry that can leave the registry while a caller waits for it.
//
// A caller looks an entry up in a registry (under the lock of the registry), then locks the entry to work on it
// (under the lock of the entry): the registry lock is not held meanwhile, so that one slow piece of work does not
// stop the others. The entry may leave the registry between the two steps. [Do] handles that: it never
// runs work under a lock that was retired, it looks the entry up again.
package lease

import (
	"sync"
)

// Lock is the lock of one entry. The zero value is an unlocked entry that is not retired.
type Lock struct {
	mu      sync.Mutex
	retired bool
}

// Retire marks the entry as gone, then runs onRetire under the lock of the entry. It waits for the caller that
// holds the lock, whose work is then complete when onRetire runs: it can close what that work built. Nobody runs
// work on a retired entry through [Do] afterwards. onRetire may be nil.
func (l *Lock) Retire(onRetire func()) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.retired = true

	if onRetire != nil {
		onRetire()
	}
}

// run runs work under the lock of the entry and reports true, or reports false without running it when the entry
// was retired.
func (l *Lock) run(work func()) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.retired {
		return false
	}

	work()

	return true
}

// Do looks an entry up with lookup and runs work under its lock. When the entry was retired between the lookup and
// the lock, it looks up again, so work runs on the entry that replaced it; the error of the lookup is returned
// when there is none, and work does not run. The lock is released when work returns.
func Do(lookup func() (*Lock, error), work func()) error {
	for {
		lock, err := lookup()
		if err != nil {
			return err
		}

		if lock.run(work) {
			return nil
		}
	}
}
