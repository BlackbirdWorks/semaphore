package polling

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Defaults and limits of a [Config].
const (
	// DefaultConcurrency is the number of objects that one source reads at the same time.
	DefaultConcurrency = 8
	// DefaultPollInterval is the time between two passes.
	DefaultPollInterval = 60 * time.Second
	// MinPollInterval is the shortest time between two passes.
	MinPollInterval = time.Second
	// DefaultJitter is the spread of the poll interval: plus or minus 10 percent.
	DefaultJitter = 0.1
	// DefaultBackoffMax caps the wait after failed passes.
	DefaultBackoffMax = 5 * time.Minute
	// DefaultMaxSetFileBytes is the largest flag set file: they are small documents.
	DefaultMaxSetFileBytes = 1 << 20
	// MaxEntries is the number of flag files and segments files one flag set file may name, and of files a prefix of a
	// flag set file may match.
	MaxEntries = 1000
	// MaxPrefixEntries is the number of prefix entries one flag set file may have: each costs one listing per pass.
	MaxPrefixEntries = 16
	// MaxKeyBytes is the longest key a flag set file may name.
	MaxKeyBytes = 1024

	// minPassTimeout and passTimeoutPolls give the default bound of one pass: the larger of the two, so a pass has time
	// for many objects over a slow link, and a store that hangs never holds a lane for longer than a few intervals.
	minPassTimeout   = 5 * time.Minute
	passTimeoutPolls = 5

	maxStartPhase = 5 * time.Second
	// listFactor bounds the keys a source may hold, in multiples of the largest number of objects.
	listFactor = 2
	// maxMissSkip is the largest number of passes a missing flag file is not asked for again; the first wait is
	// firstMissSkip, and each one is missGrowth times the one before.
	maxMissSkip   = 8
	firstMissSkip = 2
	missGrowth    = 2
	backoffFactor = 2
	// backoffFloor is the share of the backoff that the jitter never takes: it takes up to half.
	backoffFloor = 0.5
)

// Errors of a [Config] or of a pass. Test them with [errors.Is].
var (
	// ErrInvalidSpec is returned for sources that cannot be used.
	ErrInvalidSpec = errors.New("polling: invalid sources")
	// ErrNoLister is returned when a source names a prefix of a connection whose kind cannot list (it takes a key).
	ErrNoLister = errors.New("polling: the connection cannot list keys")
	// ErrUnknownConnection is returned for a connection that is not one of the backends.
	ErrUnknownConnection = errors.New("polling: unknown connection")
	// ErrRunning is returned by a [Source.Run] while another one runs.
	ErrRunning = errors.New("polling: the source runs already")
	// ErrStopped is returned by [Source.Refresh] when [Source.Run] stops before the pass that answers the call.
	ErrStopped = errors.New("polling: the source stopped")
	// ErrPass is the cause of every failed pass: the previous state stays.
	ErrPass = errors.New("polling: pass failed")
	// ErrTooManyKeys is the cause of a listing that holds more keys than the limit allows.
	ErrTooManyKeys = errors.New("polling: too many keys under the prefix")
)

// Backend is what a pass needs from one connection of the bootstrap file. The connection layer builds it from the kind
// of the connection: a kind that cannot list a prefix has no Lister, so a source on it is refused when the sources are
// set, never found out by a type assertion.
type Backend struct {
	// Store reads one object.
	Store objectstore.ObjectStore
	// Lister lists a prefix; nil when the kind cannot list.
	Lister objectstore.Lister
	// ReadTwice makes a pass read an object that changed twice and compare the two reads: a writer that is still
	// writing (a local file) changes the bytes between them. A remote store replaces an object atomically and does not
	// need it.
	ReadTwice bool
}

// SourceSpec is a place to look: the flag set files found under a prefix of a connection, or the one flag set file that
// Key names. Key is for a connection that cannot list (an http one): it is read, never listed.
type SourceSpec struct {
	Connection string
	// Prefix is the key prefix; empty means the whole connection. A prefix that does not end with a slash gets one. It is
	// empty when Key is set.
	Prefix string
	// Key is the key of one flag set file; empty for a source that is listed.
	Key string
}

// Scheduler is the clock seam of the polling loop: the one place that waits.
type Scheduler interface {
	// Wait blocks for d, until wake delivers (a nil channel never does), or until ctx is done. It returns nil when d
	// passed or wake delivered, and the error of ctx otherwise.
	Wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error
}

type timerScheduler struct{}

// Config configures a [Source].
type Config struct {
	// Tracing are the OpenTelemetry providers of the source: with them enabled every pass has a span of its own
	// ("flagsource poll"), the parent of the requests that the pass makes. The zero value records nothing and costs
	// nothing.
	Tracing tracing.Providers
	// Scheduler waits between passes; nil is a timer.
	Scheduler Scheduler
	// Backends are the connections the sources may name, by name.
	Backends map[string]Backend
	// Logger receives one line per distinct failure; nil discards.
	Logger *slog.Logger
	// Jitter returns a value in [0, 1) that spreads the waits; nil is no spread.
	Jitter func() float64
	// Now reads the time; nil is the clock of the process.
	Now func() time.Time
	// Default is the flag set that the bootstrap file defines itself (the `flags` section): its name is
	// [flagsource.DefaultFlagSetName] and its entries name their connection. Nil when the file has none.
	Default *flagsource.SetFile
	// StartDeadline is the start deadline of the relay: until then a source that was never read is tried again after a
	// short wait after each pass (never before the wait that a store asked for), and the requests of the
	// FIRST pass of each source carry it as a context deadline, and no
	// later pass does. A request that it cuts is a retryable timeout of its source (the sources that answered are
	// applied), never a stop. Zero is none.
	StartDeadline time.Time
	// Sources say where to look.
	Sources []SourceSpec
	// PollInterval is the time between two passes (default [DefaultPollInterval]).
	PollInterval time.Duration
	// JitterFraction is the spread of the poll interval, in [0, 1). Zero with DisableJitter false means
	// [DefaultJitter].
	JitterFraction float64
	// MaxObjects is the largest number of objects of a pass (default flagspec.DefaultMaxObjects).
	MaxObjects int
	// MaxObjectBytes is the largest object (default flagspec.DefaultMaxObjectBytes).
	MaxObjectBytes int64
	// MaxTotalBytes is the largest sum of the distinct objects (default flagspec.DefaultMaxTotalBytes).
	MaxTotalBytes int64
	// MaxSetFileBytes is the largest flag set file (default [DefaultMaxSetFileBytes]).
	MaxSetFileBytes int64
	// Concurrency is the number of objects that one source reads at the same time (default [DefaultConcurrency]). Every
	// source has its own lane, so the total is the number of sources times this value; the limit of each connection still
	// caps it.
	Concurrency int
	// BackoffMax caps the wait after failed passes (default [DefaultBackoffMax]).
	BackoffMax time.Duration
	// PassTimeout bounds the reading of one pass, from the first listing to the last object. A pass that runs longer is
	// abandoned: its requests are cancelled, the previous state stays and the next pass runs after the backoff. Zero
	// means the larger of five minutes and five poll intervals.
	PassTimeout time.Duration
	// RefreshInterval is the shortest time between two passes that [Source.RefreshFiles] asks of one place; zero
	// asks without a limit. The relay sets it to server.configSync.minInterval.
	RefreshInterval time.Duration
	// DisableJitter makes every wait exact: no spread of the interval, the backoff or the start retry, no start phase.
	DisableJitter bool
}

func (timerScheduler) Wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	err := poller.Wait(ctx, d, wake)
	if err != nil {
		return fmt.Errorf("polling: %w", err)
	}

	return nil
}

func (c *Config) withDefaults() {
	c.PollInterval = cmp.Or(c.PollInterval, DefaultPollInterval)
	c.BackoffMax = cmp.Or(c.BackoffMax, DefaultBackoffMax)

	// a negative cap was no cap (the backoff has none for a value that is not above zero): zero says that
	c.BackoffMax = max(c.BackoffMax, 0)
	c.PassTimeout = cmp.Or(max(c.PassTimeout, 0), max(minPassTimeout, passTimeoutPolls*c.PollInterval))
	c.MaxObjects = cmp.Or(c.MaxObjects, flagspec.DefaultMaxObjects)
	c.MaxObjectBytes = cmp.Or(c.MaxObjectBytes, flagspec.DefaultMaxObjectBytes)
	c.MaxTotalBytes = cmp.Or(c.MaxTotalBytes, flagspec.DefaultMaxTotalBytes)
	c.MaxSetFileBytes = cmp.Or(c.MaxSetFileBytes, DefaultMaxSetFileBytes)
	c.Concurrency = cmp.Or(c.Concurrency, DefaultConcurrency)

	if c.JitterFraction == 0 && !c.DisableJitter {
		c.JitterFraction = DefaultJitter
	}

	if c.Scheduler == nil {
		c.Scheduler = timerScheduler{}
	}
}

// normalize returns the sources with their prefixes ready, and refuses what a pass could not read.
func normalize(sources []SourceSpec, backends map[string]Backend) ([]SourceSpec, error) {
	var out []SourceSpec

	for _, src := range sources {
		backend, known := backends[src.Connection]

		switch {
		case !known:
			return nil, fmt.Errorf("%w: flagSets.sources: %q", ErrUnknownConnection, src.Connection)
		case src.Key != "" && src.Prefix != "":
			return nil, fmt.Errorf(
				"%w: flagSets.sources: connection %q sets both key and prefix",
				ErrInvalidSpec,
				src.Connection,
			)
		case src.Key != "":
			if _, ok := flagsource.FormatOf(src.Key, flagsource.KindSetFile); !ok || keyProblem(src.Key) != "" {
				return nil, fmt.Errorf(
					"%w: flagSets.sources: connection %q has a key that is no flag set file",
					ErrInvalidSpec,
					src.Connection,
				)
			}

			if !slices.Contains(out, src) {
				out = append(out, src)
			}

			continue
		case backend.Lister == nil:
			return nil, fmt.Errorf("%w: flagSets.sources: connection %q", ErrNoLister, src.Connection)
		}

		prefix := src.Prefix
		if prefix != "" && !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}

		next := SourceSpec{Connection: src.Connection, Prefix: prefix}
		if !slices.Contains(out, next) {
			out = append(out, next)
		}
	}

	return out, nil
}
