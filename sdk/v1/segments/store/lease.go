package store

import (
	"fmt"
	"time"
)

// Lease is what every mutating call of a writer carries: the segment and the token of the lock that the call holds.
// The store decides, in the same step as the write wherever it can, whether the token holds a live lock of the segment.
// There is no call that mutates a segment without one, and an empty token is refused with [ErrBadOptions]: a writer
// cannot forget the lock, the compiler sees to it.
type Lease struct {
	// Ref is the segment that the lock belongs to.
	Ref *Ref
	// Token is the token that the lock of the segment must hold, alive.
	Token string
	// TTL is the life of the lock. A store that cannot check the lock in the step of the write (the metadata key lies
	// in another slot than the lock key) renews the lock to this life right before the write.
	TTL time.Duration
}

// Check refuses a lease that names no segment or no token with [ErrBadOptions].
func (l *Lease) Check() error {
	if l == nil || l.Ref == nil || l.Token == "" || l.TTL <= 0 {
		return fmt.Errorf("%w: a mutating call needs the segment, the token and the life of its lock", ErrBadOptions)
	}

	return nil
}
