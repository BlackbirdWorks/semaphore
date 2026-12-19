package mock

import (
	"context"
	"sync"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// NotificationService is a mock notification service that counts its calls.
type NotificationService struct {
	NotifyCalls int
	CloseCalled bool
	mu          sync.Mutex
}

// Notify records a call to the notification service.
func (n *NotificationService) Notify(_ context.Context, _, _ map[string]flagdef.Flag) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.NotifyCalls++
}

// Close records that the notification service was closed.
func (n *NotificationService) Close(context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.CloseCalled = true

	return nil
}

// GetNotifyCalls returns the number of Notify calls.
func (n *NotificationService) GetNotifyCalls() int {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.NotifyCalls
}

// WasCloseCalled reports whether Close was called.
func (n *NotificationService) WasCloseCalled() bool {
	return n.CloseCalled
}
