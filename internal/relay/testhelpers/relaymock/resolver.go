package relaymock

import (
	"sync"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// Resolver is a [service.FlagSetResolver] that answers what a test gives it.
type Resolver struct {
	service.NoResolverCapabilities

	// Set is the flag set of every key; it is not served when Err is set or when it is nil.
	Set service.FlagSet
	// Err is the error of the lookup of the flag set and of its name.
	Err error
	// Keyed, when not nil, answers per key and replaces Set, Name and Err: the flag set, the name and the error of
	// the lookup of every key (the empty key is the public one). A key that is not in it has no flag set.
	Keyed   map[string]KeyedAnswer
	lookups map[string]int
	// Name is the name of the flag set of every key.
	Name string
	// Default is the answer of IsDefaultFlagSet.
	Default bool

	mu sync.Mutex
}

// KeyedAnswer is what a [Resolver] answers to one key.
type KeyedAnswer struct {
	Set  service.FlagSet
	Err  error
	Name string
}

// FlagSetLookups returns how many times the flag set of the key was looked up.
func (r *Resolver) FlagSetLookups(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.lookups[key]
}

var _ service.FlagSetResolver = (*Resolver)(nil)

// FlagSet returns the flag set of the key.
//
//nolint:ireturn // implements service.FlagSetResolver
func (r *Resolver) FlagSet(key string) (service.FlagSet, error) {
	r.mu.Lock()
	if r.lookups == nil {
		r.lookups = map[string]int{}
	}

	r.lookups[key]++
	r.mu.Unlock()

	if r.Keyed != nil {
		answer := r.Keyed[key]
		if answer.Err != nil || answer.Set == nil {
			return nil, answer.Err
		}

		return answer.Set, nil
	}

	if r.Set == nil {
		return nil, r.Err
	}

	return r.Set, r.Err
}

// FlagSetName returns the name of the flag set of the key.
func (r *Resolver) FlagSetName(key string) (string, error) {
	if r.Keyed != nil {
		answer := r.Keyed[key]

		return answer.Name, nil
	}

	return r.Name, r.Err
}

// IsDefaultFlagSet reports whether the resolver serves one flag set for every key.
func (r *Resolver) IsDefaultFlagSet() bool { return r.Default }
