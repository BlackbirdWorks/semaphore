package resolver

import (
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// Normalization is applied once to the id of a lookup, before the cache and the store.
type Normalization string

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
	// DefaultMaxOverdue is the number of overdue shared calls from which no new call is started (see Options.MaxOverdue).
	DefaultMaxOverdue = 8
	// DefaultMaxIDBytes is the longest id that is looked up: a longer one is left Unknown and never sent to the store.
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

// SegmentOptions are the settings of one segment. A zero field takes its default.
type SegmentOptions struct {
	// Normalize is applied to the ids. Empty means NormalizeNone.
	Normalize Normalization
	// TTL is how long a Member is cached. Zero means DefaultTTL.
	TTL time.Duration
	// NegativeTTL is how long a NotMember is cached. Zero means DefaultNegativeTTL.
	NegativeTTL time.Duration
	// MaxEntries bounds the entries of the cache of the segment. Zero means DefaultMaxEntries.
	MaxEntries int
	// Shards is the number of locks of the cache. Zero means DefaultShards, 1 is one lock.
	Shards int
	// BreakerFailures is the number of consecutive failed calls that open the breaker. Zero means
	// DefaultBreakerFailures.
	BreakerFailures int
	// BreakerCooldown is how long the breaker stays open before it lets one probe through. Zero means
	// DefaultBreakerCooldown.
	BreakerCooldown time.Duration
	// NoCache turns the cache of the segment off.
	NoCache bool
	// NoBreaker turns the breaker of the segment off.
	NoBreaker bool
	// Versioned makes [Resolver.RefreshVersions] ask for the version of the segment. Without it the segment has no
	// version and only the time-to-live applies.
	Versioned bool
}

func (o SegmentOptions) validate(name string) error {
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
func (o SegmentOptions) withDefaults() SegmentOptions {
	if o.Normalize == "" {
		o.Normalize = NormalizeNone
	}

	o.TTL = orDuration(o.TTL, DefaultTTL)
	o.NegativeTTL = orDuration(o.NegativeTTL, DefaultNegativeTTL)
	o.BreakerCooldown = orDuration(o.BreakerCooldown, DefaultBreakerCooldown)
	o.MaxEntries = orInt(o.MaxEntries, DefaultMaxEntries)
	o.Shards = orInt(o.Shards, DefaultShards)
	o.BreakerFailures = orInt(o.BreakerFailures, DefaultBreakerFailures)

	return o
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

// Options configures a Resolver.
type Options struct {
	Observer      Observer
	Segments      map[string]SegmentOptions
	Now           func() time.Time
	Default       SegmentOptions
	CallTimeout   time.Duration
	ExistsTimeout time.Duration
	MaxOverdue    int
	MaxIDBytes    int
	ShutdownGrace time.Duration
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
