package segment

import "context"

// The interfaces below are optional: a Provider may implement them, and the code that owns the provider (the relay
// proxy) reaches them with a type assertion, so it can start, stop and report on any store in the same way. The
// engine does not call them, and the Provider interface does not change.

// Initializer is implemented by a provider that has something to check or prepare before the first lookup. Init
// returns an error when the store cannot serve lookups.
type Initializer interface {
	Init(ctx context.Context) error
}

// Shutdowner is implemented by a provider that holds a resource that must be released. Shutdown is safe to call
// more than once: the second call returns nil.
type Shutdowner interface {
	Shutdown(ctx context.Context) error
}

// Existencer is implemented by a provider that can tell whether a segment is loaded. The answers are in the order
// of names: Member means loaded, NotMember means not, Unknown means the provider could not tell.
type Existencer interface {
	Exists(ctx context.Context, names []string) ([]State, error)
}

// AtomicExistencer is implemented by a provider that can answer "is the segment loaded" and "is the id a member" from
// one consistent read of its store, so a segment that is created or removed while a lookup runs is seen whole or not
// at all: the lookup is Unknown (not loaded), or answered from one state of the members, never a NotMember that
// matches no state of the segment.
//
// AtomicExistence reports whether the provider does that now, for the lookups that it answers with a missing segment
// as Unknown. It is false for a provider that cannot (the store has no transaction), that was configured not to, or
// that has no existence check at all (a missing segment is a non-member by its settings). A provider that is not an
// AtomicExistencer is the same as one that reports false. The method is cheap and safe for concurrent use.
//
// A provider that reports false keeps the non-atomic behaviour that it documents: the existence and the membership
// are two reads, and an answer that was given between them can be wrong.
type AtomicExistencer interface {
	AtomicExistence() bool
}

// HasAtomicExistence reports whether provider is an [AtomicExistencer] that reports true. A nil provider, one that is
// not an AtomicExistencer, and one that reports false give false: the caller falls back to the non-atomic behaviour.
func HasAtomicExistence(provider Provider) bool {
	atomic, ok := provider.(AtomicExistencer)

	return ok && atomic.AtomicExistence()
}

// Health is a snapshot of the health of a provider.
type Health struct {
	// Failure is the class of the failure of the last call, empty when it succeeded. It never holds an id or a key.
	Failure string
	// Ready is true once the provider answered a call.
	Ready bool
	// Closed is true after Shutdown.
	Closed bool
}

// HealthReporter is implemented by a provider that reports its health.
type HealthReporter interface {
	Health() Health
}

// StaleReporter is implemented by a provider that can answer from data that is older than it should be, for example a
// snapshot that could not be refreshed and keeps its last known good set. The evaluation reports the status
// [StatusStale] for the evaluations that it served while Stale is true; the answers are still used.
type StaleReporter interface {
	Stale() bool
}
