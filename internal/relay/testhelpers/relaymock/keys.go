package relaymock

import (
	"slices"
	"sync"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// Keys is the [service.KeySource] of a test: the keys are fixed.
type Keys struct {
	// Admin are the admin keys.
	Admin []string
	// Evaluation are the keys that evaluate.
	Evaluation []string
}

var _ service.KeySource = Keys{}

// AuthenticationEnabled reports whether the evaluation requests must carry an accepted key: there is an evaluation key.
func (k Keys) AuthenticationEnabled() bool { return len(k.Evaluation) > 0 }

// KeyExists reports whether the key is accepted.
func (k Keys) KeyExists(apiKey string) bool {
	return slices.Contains(k.Evaluation, apiKey) || slices.Contains(k.Admin, apiKey)
}

// AdminKeyExists reports whether the key is an admin key.
func (k Keys) AdminKeyExists(apiKey string) bool { return slices.Contains(k.Admin, apiKey) }

// LiveKeys is a [service.KeySource] whose keys a test replaces while the server runs, as a reload does.
type LiveKeys struct {
	keys Keys
	mu   sync.RWMutex
}

var _ service.KeySource = (*LiveKeys)(nil)

// NewLiveKeys returns a source that starts with the keys.
func NewLiveKeys(keys Keys) *LiveKeys { return &LiveKeys{keys: keys} }

// Replace swaps the keys: the next request sees them.
func (l *LiveKeys) Replace(keys Keys) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.keys = keys
}

// AuthenticationEnabled reports whether the requests must carry an accepted key.
func (l *LiveKeys) AuthenticationEnabled() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.keys.AuthenticationEnabled()
}

// KeyExists reports whether the key is accepted.
func (l *LiveKeys) KeyExists(apiKey string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.keys.KeyExists(apiKey)
}

// AdminKeyExists reports whether the key is an admin key.
func (l *LiveKeys) AdminKeyExists(apiKey string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.keys.AdminKeyExists(apiKey)
}
