package deltaset

import (
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// The defaults of [Config].
const (
	// DefaultOverlap is how far before the high water mark a delta reaches, to cover writer clock skew and index lag.
	DefaultOverlap = 2 * time.Minute
	// DefaultBackstopEvery is the elapsed time after which a pass reads the whole file whatever the count says.
	DefaultBackstopEvery = time.Hour
	// DefaultReconcileEvery is the elapsed time after which a pass in [TombstoneMode] reads the whole file.
	DefaultReconcileEvery = 10 * time.Minute
	// DefaultStaleGrace is how long full reads that are older than the held state are refused before the store's state
	// is taken as it is: the bound on how long a relay serves flags a restored (or rebuilt) store no longer has.
	DefaultStaleGrace = 30 * time.Second
)

// ErrInvalidConfig is the error of a [Config] that [New] refuses.
var ErrInvalidConfig = errors.New("deltaset: invalid config")

// Mode is how a set learns of hard deletes.
type Mode int

const (
	// CountMode is for a store that gives an exact count of live items with the delta.
	CountMode Mode = iota + 1
	// TombstoneMode is for a store without a cheap exact count: deletes arrive as tombstone items.
	TombstoneMode
)

// String is the name of the mode.
func (m Mode) String() string {
	switch m {
	case CountMode:
		return "count"
	case TombstoneMode:
		return "tombstone"
	default:
		return "invalid"
	}
}

// Config is what an adapter chooses for a set. A zero duration means the default (so no overlap cannot be asked for:
// use one millisecond); a negative one is refused.
type Config struct {
	// Elapsed is the monotonic time since a fixed start (the injected clock seam). The default measures with
	// [clock.Since] from the creation of the set.
	Elapsed func() time.Duration
	// Mode is required.
	Mode Mode
	// Overlap is how far before the high water mark a delta reaches.
	Overlap time.Duration
	// BackstopEvery is the interval of the unconditional full read.
	BackstopEvery time.Duration
	// ReconcileEvery is the interval of the full read in [TombstoneMode].
	ReconcileEvery time.Duration
	// StaleGrace is how long full reads older than the held state are refused (see [Set.Full]).
	StaleGrace time.Duration
}

// Validate refuses a mode that is not one of the two and a negative duration.
func (c Config) Validate() error {
	if c.Mode != CountMode && c.Mode != TombstoneMode {
		return fmt.Errorf("%w: mode %d", ErrInvalidConfig, int(c.Mode))
	}

	for _, bad := range []struct {
		name string
		d    time.Duration
	}{
		{"overlap", c.Overlap}, {"backstopEvery", c.BackstopEvery}, {"reconcileEvery", c.ReconcileEvery},
		{"staleGrace", c.StaleGrace},
	} {
		if bad.d < 0 {
			return fmt.Errorf("%w: %s is negative", ErrInvalidConfig, bad.name)
		}
	}

	return nil
}

// WithDefaults is the config with every zero value replaced by its default.
func (c Config) WithDefaults() Config {
	if c.Overlap == 0 {
		c.Overlap = DefaultOverlap
	}

	if c.BackstopEvery == 0 {
		c.BackstopEvery = DefaultBackstopEvery
	}

	if c.ReconcileEvery == 0 {
		c.ReconcileEvery = DefaultReconcileEvery
	}

	if c.StaleGrace == 0 {
		c.StaleGrace = DefaultStaleGrace
	}

	if c.Elapsed == nil {
		start := clock.Start()
		c.Elapsed = func() time.Duration { return clock.Since(start) }
	}

	return c
}
