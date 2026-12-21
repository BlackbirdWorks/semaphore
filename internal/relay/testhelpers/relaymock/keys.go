package relaymock

import (
	"slices"
	"sync"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

var _ service.KeySource = Keys{}

var _ service.KeySource = (*LiveKeys)(nil)

// Keys is the [service.KeySource] of a test: the keys are fixed.
type Keys struct {
	// Admin are the admin keys.
	Admin []string
	// Evaluation are the keys that evaluate.
	Evaluation []string
}

// LiveKeys is a [service.KeySource] whose keys a test replaces while the server runs, as a reload does.
type LiveKeys struct {
	keys Keys
	mu   sync.RWMutex
}

// AuthenticationEnabled reports whether the evaluation requests must carry an accepted key: there is an evaluation key.
func (k Keys) AuthenticationEnabled() bool { return len(k.Evaluation) > 0 }

// KeyExists reports whether the key is accepted.
func (k Keys) KeyExists(apiKey string) bool {
	return slices.Contains(k.Evaluation, apiKey) || slices.Contains(k.Admin, apiKey)
}

// AdminKeyExists reports whether the key is an admin key.
func (k Keys) AdminKeyExists(apiKey string) bool { return slices.Contains(k.Admin, apiKey) }

// MaxKeyLen returns the length of the longest configured key, or 0 when none is configured.
func (k Keys) MaxKeyLen() int {
	maxLen := 0
	for _, key := range k.Evaluation {
		maxLen = max(maxLen, len(key))
	}

	for _, key := range k.Admin {
		maxLen = max(maxLen, len(key))
	}

	return maxLen
}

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

// MaxKeyLen returns the length of the longest configured key, or 0 when none is configured.
func (l *LiveKeys) MaxKeyLen() int {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.keys.MaxKeyLen()
}
