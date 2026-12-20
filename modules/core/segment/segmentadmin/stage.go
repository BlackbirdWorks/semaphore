package segmentadmin

import (
	"time"
)

// Stage is one batch of members for the temporary key of an import, see [Locker.StageAdd].
type Stage struct {
	// Lock is the lock key and Token the token that it must hold: otherwise nothing is written.
	Lock, Token string
	// Tmp is the temporary key.
	Tmp string
	// Members are the members of the batch.
	Members []string
	// TTL is the new expiry of the temporary key and LockTTL the one of the lock.
	TTL, LockTTL time.Duration
	// First is true for the first batch, the only one that may create the temporary key.
	First bool
}
