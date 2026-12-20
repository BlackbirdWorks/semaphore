package notifier

import (
	"context"
)

// Notifier is the interface to represent a Semaphore notifier.
type Notifier interface {
	// Notify is the function doing all the work when a Notifier is called. ctx carries the logger of the caller and
	// ends the call: an outgoing request in progress is cancelled with it, so that a shutdown is not held by it.
	Notify(ctx context.Context, cache DiffCache) error
}
