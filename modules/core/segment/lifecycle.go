package segment

import (
	"context"
	"time"
)

// The interfaces below are optional behaviour of a [Provider]: it states which it has in [Provider.Capabilities], and
// the code that owns the provider (the relay proxy) reaches them there, so it can start, stop and report on any store
// in the same way. The engine calls only [StaleReporter] and the marker of [Capabilities.AnswersFromMemory].

// Capabilities is the optional behaviour of a [Provider]: a nil field, or false, is a behaviour that the provider has
// not. The value is cheap and made on each call; the fields point to the provider itself, or to a part of it.
type Capabilities struct {
	// Initializer is set for a provider that has something to check or prepare before the first lookup.
	Initializer Initializer
	// Shutdowner is set for a provider that holds a resource that must be released.
	Shutdowner Shutdowner
	// Accelerator is set for a provider that has a cache in front of its store (DAX): the relay checks the cache off
	// the request path, so that its state is true without lookups.
	Accelerator AcceleratorChecker
	// Existencer is set for a provider that can tell whether a segment is loaded.
	Existencer Existencer
	// Health is set for a provider that reports its health.
	Health HealthReporter
	// Atomic is set for a provider that can answer from one consistent read of its store, see [AtomicExistencer].
	Atomic AtomicExistencer
	// Stale is set for a provider that can answer from data that is older than it should be.
	Stale StaleReporter
	// Reconnect is set for a provider whose connection to the store is opened again in the background after a loss: it
	// counts those reconnects. A caller that guards the provider (the circuit breaker of the resolver) learns from it
	// that the store answers again.
	Reconnect ReconnectReporter
	// AnswersFromMemory is true for a provider that can answer from memory after the context of the request has ended:
	// the evaluation calls it then too (the other providers are not called), and a lookup that it could not answer
	// stays Unknown.
	AnswersFromMemory bool
}

// NoCapabilities is the default of the method Capabilities of [Provider]: a provider that has none embeds it. A type
// that has some defines the method itself, which wins over the embedded one.
type NoCapabilities struct{}

// Capabilities returns none.
func (NoCapabilities) Capabilities() Capabilities { return Capabilities{} }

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
// that has no existence check at all (a missing segment is a non-member by its settings). A provider that states no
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
	if provider == nil {
		return false
	}

	atomic := provider.Capabilities().Atomic

	return atomic != nil && atomic.AtomicExistence()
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

// Accelerator states, in [AcceleratorStatus.State].
const (
	// AcceleratorIdle is the state of an accelerator that no lookup has used yet.
	AcceleratorIdle = "idle"
	// AcceleratorConnecting is the state of an accelerator whose client is still being built: no request was answered
	// yet and none failed. It ends with the first answer or, after a bound, as a failure.
	AcceleratorConnecting = "connecting"
	// AcceleratorOK is the state of an accelerator whose last request succeeded.
	AcceleratorOK = "ok"
	// AcceleratorFailing is the state of an accelerator whose last request failed.
	AcceleratorFailing = "failing"
)

// AcceleratorChecker is implemented by a provider that has a cache in front of its store.
type AcceleratorChecker interface {
	// NeedsAcceleratorCheck reports whether the relay must send a check now: the state is not ok, or it is ok and no
	// lookup went through the cache since the last check (a lookup that did keeps the state fresh). When it is ok and
	// one did, this returns false and counts that lookup as seen.
	NeedsAcceleratorCheck() bool
	// CheckAccelerator sends one request to the cache and returns the state after it.
	CheckAccelerator(ctx context.Context) string
}

// AcceleratorStatus is what a store connection tells of the cache in front of it (DAX for DynamoDB). A failing
// accelerator fails the lookups that go through it, but never makes the relay unready: the flags still serve.
type AcceleratorStatus struct {
	// FailedAt is when the last failure happened, in UTC; zero when none did.
	FailedAt time.Time `json:"lastFailureAt,omitzero"`
	// Failures counts the failed calls to the accelerator by class (a call sends one request for each 100 keys).
	Failures map[string]uint64 `json:"failures,omitempty"`
	// State is [AcceleratorIdle], [AcceleratorConnecting], [AcceleratorOK] or [AcceleratorFailing]; empty when none is
	// configured.
	State string `json:"state,omitempty"`
	// LastFailure is the class of the last failure, kept after a recovery; empty when none happened.
	LastFailure string `json:"lastFailure,omitempty"`
	// Requests counts the requests sent to the accelerator.
	Requests uint64 `json:"requests"`
	// Bypassed counts the lookups that read the store itself, although an accelerator is configured.
	Bypassed uint64 `json:"bypassedLookups"`
	// Configured is true when the connection has an accelerator.
	Configured bool `json:"configured"`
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

// Reconnects counts the reconnects that a provider runs in the background to open a lost connection to the store. The
// counts only grow.
type Reconnects struct {
	// Started is the number of reconnects that began.
	Started uint64 `json:"started"`
	// Succeeded is the number of reconnects that ended with a real answer of the store: the store answers again.
	Succeeded uint64 `json:"succeeded"`
	// Failed is the number of reconnects that ended without one (the connect timeout, or the stop of the relay).
	Failed uint64 `json:"failed"`
}

// ReconnectReporter is implemented by a provider that reopens a lost connection in the background.
type ReconnectReporter interface {
	// Reconnects returns the counts of the reconnects of the connection of the provider. The counts of a connection
	// that several providers share are the sum of all of them.
	Reconnects() Reconnects
}
