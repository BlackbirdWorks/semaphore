package resolver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	// NormalizeNone leaves the id as it is. It is the default.
	NormalizeNone Normalization = "none"
	// NormalizeTrimLower trims the white space around the id and lowers it.
	NormalizeTrimLower Normalization = "trimLower"
)

// The defaults of a segment whose option is zero.
const (
	DefaultTTL             = 30 * time.Second
	DefaultNegativeTTL     = 5 * time.Second
	DefaultMaxEntries      = 10000
	DefaultShards          = 16
	DefaultBreakerFailures = 5
	DefaultBreakerCooldown = 10 * time.Second
	DefaultCallTimeout     = 2 * time.Second
	// DefaultWaitGrace is how long waiters and the overdue check wait past CallTimeout for the store to finish
	// unwinding at its deadline and deliver partial answers (for instance from healthy cluster nodes while another
	// node hangs). A store that still has not returned after CallTimeout + DefaultWaitGrace times out and counts
	// as overdue.
	DefaultWaitGrace = 50 * time.Millisecond
	// DefaultMaxOverdue is the number of overdue shared calls from which no new call is started (see Options.MaxOverdue).
	DefaultMaxOverdue = 8
	// DefaultMaxIDBytes is the longest id that is looked up: a longer one is not a member and is never sent to the store.
	DefaultMaxIDBytes = 512
	// DefaultShutdownGrace is how long the Shutdown of the store may run past the deadline of the first Shutdown of
	// the resolver (see Options.ShutdownGrace).
	DefaultShutdownGrace = 5 * time.Second
)

var (
	// ErrInvalidOptions is wrapped by the errors of options that are not valid.
	ErrInvalidOptions = errors.New("resolver: invalid options")
	// ErrNilProvider is returned when the wrapped provider is nil.
	ErrNilProvider = errors.New("resolver: nil provider")

	errNegative      = errors.New("a duration or count must not be negative")
	errBadName       = errors.New("invalid segment name")
	errBadNormalizer = errors.New("invalid normalization: want none or trimLower")
)

// Normalization is applied once to the id of a lookup, before the cache and the store.
type Normalization string

// SegmentOptions are the settings of one segment. A zero field takes its default.
type SegmentOptions struct {
	// Normalize is applied to the ids. Empty means NormalizeNone.
	Normalize Normalization
	// Identity says what the segment is (its definition). A segment that is reconfigured with another Identity is a new
	// object: an empty cache, a new breaker, no version. Empty is the same identity for every call.
	Identity string
	// Missing is what a set that does not exist in the store means, for a segment with Hold: a missing set is held as
	// an empty one when it means NotMember, and not held when it means Unknown. Empty means MissingNotMember.
	Missing segment.MissingKey
	// BreakerFailures is the number of consecutive failed calls that open the breaker. Zero means
	// DefaultBreakerFailures.
	BreakerFailures int
	// MaxEntries bounds the entries of the cache of the segment. Zero means DefaultMaxEntries.
	MaxEntries int
	// Shards is the number of locks of the cache. Zero means DefaultShards, 1 is one lock.
	Shards int
	// NegativeTTL is how long a NotMember is cached. Zero means DefaultNegativeTTL.
	NegativeTTL time.Duration
	// BreakerCooldown is how long the breaker stays open before it lets one probe through. Zero means
	// DefaultBreakerCooldown.
	BreakerCooldown time.Duration
	// TTL is how long a Member is cached. Zero means DefaultTTL.
	TTL time.Duration
	// NoCache turns the cache of the segment off.
	NoCache bool
	// NoBreaker turns the breaker of the segment off.
	NoBreaker bool
	// Versioned makes [Resolver.RefreshVersions] ask for the version of the segment. Without it the segment has no
	// version and only the time-to-live applies.
	Versioned bool
	// Hold lets the segment hold its whole set in memory when it fits in MaxEntries, see [Resolver.RefreshHeld]. It
	// needs the cache: a segment with NoCache never holds. The resolver answers from the set only after a step of
	// RefreshHeld has read it; until then the lookups go to the store. While a set is read again, the old and the new
	// set are both in memory for a short time.
	Hold bool
}

// Options configures a Resolver.
type Options struct {
	// Observer (optional) receives the calls and the breaker transitions.
	Observer Observer
	// Gate (optional) caps the calls of lookups that run at once. Resolvers that are given one gate share its places.
	// Nil is no cap.
	Gate *Gate
	// LineContext (optional) returns the context that a line of the resolver is written with, from the context of the
	// call, so that the line goes to the logger that context carries ([logctx.With]). It is asked only when a line
	// may be written. Nil uses the context of the call.
	LineContext func(context.Context) context.Context
	// Segments holds the settings of the named segments. A segment that is not here uses Default.
	Segments map[string]SegmentOptions
	// Now (optional) is the clock of the resolver: the age of the cached answers, the cool-down of the breakers and
	// the deadline of a shutdown are read from it. Nil is the elapsed-time clock of the process ([clock.Mono]). An
	// embedder that runs the resolver against a clock of its own (a simulation, a test of its own flow) passes it
	// here.
	Now func() time.Time
	// Connection (optional) is the name of the connection of the store, for the lines about the breakers.
	Connection string
	// Default is the settings of the segments that Segments does not name.
	Default SegmentOptions
	// CallTimeout bounds the shared call to the store, which does not depend on the context of any one caller.
	// Waiters and the overdue check wait DefaultWaitGrace past CallTimeout for the store to finish returning at its
	// deadline. Zero means DefaultCallTimeout.
	CallTimeout time.Duration
	// ExistsTimeout bounds the shared call that asks the store whether a segment exists, apart from the lookups of
	// members. The overdue check waits DefaultWaitGrace (50ms) past ExistsTimeout, and an answer arriving inside that
	// grace is accepted. Zero means CallTimeout.
	ExistsTimeout time.Duration
	// MaxOverdue is the number of shared calls still running after their call timeout (a store that ignores its
	// context) from which no new call is started: the lookups that would need one are Unknown with ErrOverdue. It is
	// a threshold checked when a lookup would start a call, not a hard cap: calls that are started together, or just
	// before the count reaches it, can leave more overdue calls than MaxOverdue. Zero means DefaultMaxOverdue.
	MaxOverdue int
	// MaxIDBytes is the longest id, in bytes, that the resolver looks up. A longer id is not a member (it can never be
	// stored), is not cached and is not sent to the store. Zero means DefaultMaxIDBytes.
	MaxIDBytes int
	// ShutdownGrace bounds the Shutdown of the store. The context that the resolver passes to it ends ShutdownGrace
	// after the deadline of the context of the first Shutdown of the resolver (ShutdownGrace after the call when that
	// context has no deadline), so a store that stops only when its context ends does not stay pending after every
	// caller has left. Zero means DefaultShutdownGrace.
	ShutdownGrace time.Duration
}

func (o *SegmentOptions) validate(name string) error {
	if !segment.ValidName(name) {
		return fmt.Errorf("%w: %w: %q", ErrInvalidOptions, errBadName, name)
	}

	switch o.Normalize {
	case "", NormalizeNone, NormalizeTrimLower:
	default:
		return fmt.Errorf("%w: %q: %w, got %q", ErrInvalidOptions, name, errBadNormalizer, o.Normalize)
	}

	if o.TTL < 0 || o.NegativeTTL < 0 || o.MaxEntries < 0 || o.Shards < 0 || o.BreakerFailures < 0 ||
		o.BreakerCooldown < 0 {
		return fmt.Errorf("%w: %q: %w", ErrInvalidOptions, name, errNegative)
	}

	return nil
}

// withDefaults returns the options with every zero field set to its default.
func (o *SegmentOptions) withDefaults() SegmentOptions {
	out := *o

	if out.Normalize == "" {
		out.Normalize = NormalizeNone
	}

	out.TTL = orDuration(out.TTL, DefaultTTL)
	out.NegativeTTL = orDuration(out.NegativeTTL, DefaultNegativeTTL)
	out.BreakerCooldown = orDuration(out.BreakerCooldown, DefaultBreakerCooldown)
	out.MaxEntries = orInt(out.MaxEntries, DefaultMaxEntries)
	// more shards than entries do nothing: the cache has at most one shard for each entry
	out.Shards = min(orInt(out.Shards, DefaultShards), out.MaxEntries)
	out.BreakerFailures = orInt(out.BreakerFailures, DefaultBreakerFailures)

	return out
}

func orDuration(v, fallback time.Duration) time.Duration {
	if v == 0 {
		return fallback
	}

	return v
}

func orInt(v, fallback int) int {
	if v == 0 {
		return fallback
	}

	return v
}

func (o *Options) validate() error {
	if o.CallTimeout < 0 || o.MaxIDBytes < 0 || o.MaxOverdue < 0 || o.ShutdownGrace < 0 || o.ExistsTimeout < 0 {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errNegative)
	}

	err := o.Default.validate("default")
	if err != nil {
		return err
	}

	for name, seg := range o.Segments {
		err = seg.validate(name)
		if err != nil {
			return err
		}
	}

	return nil
}
