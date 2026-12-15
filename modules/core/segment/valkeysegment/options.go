package valkeysegment

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The defaults and limits are the ones of package redisproto.
const (
	// DefaultTimeout is the per-call timeout when Options.Timeout is zero.
	DefaultTimeout = redisproto.DefaultTimeout
	// DefaultKeyPrefix is the prefix of the keys of the segments when Options.KeyPrefix is empty.
	DefaultKeyPrefix = redisproto.DefaultKeyPrefix
	// DefaultMaxIDBytes is the longest id that is looked up when Options.MaxIDBytes is zero.
	DefaultMaxIDBytes = redisproto.DefaultMaxIDBytes
	// MaxIDsPerCommand is the most ids that one SMISMEMBER carries: a segment with more ids in a call is several
	// commands in the same DoMulti.
	MaxIDsPerCommand = redisproto.MaxIDsPerCommand
	// MaxInitProbes is the most namespaces that Init probes.
	MaxInitProbes = redisproto.MaxInitProbes
)

// Pipelining is how the valkey-go client sends the commands of a call. It only applies to a client that [Dial]
// creates. The names are the ones of the relay proxy configuration.
type Pipelining string

const (
	// PipeliningAlways (default) pipelines in the background even for a call that is alone on a connection. A
	// connection that fails inside a batch keeps the replies already read (the others are Unknown), and a cancel of
	// the caller ends the call at once. The commands of calls that ended at their timeout or cancel stay queued until
	// the store answers or the connection closes (about 1.5 times ConnWriteTimeout): against a store that never answers
	// the ring of 1024 commands fills and later calls wait beyond their timeout (measured: 6 s with ConnWriteTimeout 4 s).
	// Exposed to the unsolicited-reply panic of valkey-go (see the package doc).
	PipeliningAlways Pipelining = "always"
	// PipeliningAuto is the default of valkey-go: a call that is alone on a connection is written and read
	// synchronously, and the background reader starts under concurrent load. A transport failure inside a batch
	// loses the whole batch (all Unknown), and a cancel is seen only when the deadline of the call passes: a reply
	// that arrives after the cancel and before the deadline is returned as the answer (a correct one). Alone on a
	// connection it is not exposed to the unsolicited-reply panic; under concurrent load it is. A cancelled lookup returns
	// at its call timeout at the latest, and a timeout closes the connection, so a store that never answers cannot make
	// calls queue: every lookup ends at its timeout.
	PipeliningAuto Pipelining = "auto"
)

// The bounds of Options.ConnWriteTimeout.
const (
	// MinConnWriteTimeout is the least ConnWriteTimeout that is accepted (see [redisproto.MinConnWriteTimeout]).
	MinConnWriteTimeout = redisproto.MinConnWriteTimeout
	// MaxConnWriteTimeout is the most ConnWriteTimeout that is accepted.
	MaxConnWriteTimeout = redisproto.MaxConnWriteTimeout
	// minDefaultConnWriteTimeout is the floor of the default: ten times the call timeout, but not under a second.
	minDefaultConnWriteTimeout = time.Second
	// connWriteTimeoutFactor is how many call timeouts the default ConnWriteTimeout is.
	connWriteTimeoutFactor = 10
)

// MaxClusterConcurrency is the most DoMulti calls that one lookup call has in flight on a cluster client with
// Options.Atomic: each hash slot of the sets is a transaction in a DoMulti of its own, and the member keys of the
// keys layout are one more DoMulti. A call that reaches more slots goes out in waves of this size.
const MaxClusterConcurrency = 16

// DefaultConnWriteTimeout is the ConnWriteTimeout that [Dial] sets when the option is zero: ten call timeouts (zero
// call timeout means DefaultTimeout), at least one second and at most MaxConnWriteTimeout.
func DefaultConnWriteTimeout(callTimeout time.Duration) time.Duration {
	if callTimeout <= 0 {
		callTimeout = DefaultTimeout
	}

	return min(max(callTimeout*connWriteTimeoutFactor, minDefaultConnWriteTimeout), MaxConnWriteTimeout)
}

// Options configures a Provider. Pipelining, BlockingPipeline, Retry and ConnWriteTimeout configure the client that
// [Dial] creates; [New] ignores them and does not check them.
type Options struct {
	// Segments maps a segment name to where its members are. A lookup of a segment that is not here stays Unknown:
	// a flag can never choose a key.
	Segments map[string]SegmentOptions
	// Observer (optional) receives one Observation per call, except for a call with no lookup and a call after
	// Shutdown.
	Observer Observer
	// Atomic puts the commands of a call in one MULTI/EXEC. Unset (nil) means on, except for a client that [Dial]
	// creates with replica reads (ClientOption.SendToReplicas or ReplicaOnly): then off, with one INFO line to
	// Logger. On, all the lookups of a call (every set and keys segment) go to the store in one batch of MULTI, the
	// commands and EXEC: one flush and one round trip, and the server runs the commands with nothing in between, so
	// with MissingUnknown a set that is removed or expires during the call is missing for both its EXISTS and its
	// SMISMEMBER. The user needs the MULTI and EXEC permissions: when it has not, Init fails if Atomic is true here,
	// and if Atomic is unset it turns the transaction off for the provider and logs one warning (see Status). On a
	// cluster client a transaction cannot span hash slots: the sets go in one transaction for each slot, at once
	// (see MaxClusterConcurrency), and the member keys of the keys layout, each atomic alone, go in one plain
	// DoMulti that valkey-go splits by node, so a call is one round trip for each slot of a set plus one. Off, the
	// commands go in one batch with no transaction: fewer commands, and with MissingUnknown a set that disappears
	// between its two commands can answer not-a-member for a former member. A call that runs as a transaction goes
	// to the primary as a whole, also with replica reads and an explicit true: valkey-go sends a batch with MULTI to
	// one node, the primary, and only the calls without a transaction read from replicas. [New] cannot see the
	// replica reads of its client: it defaults to on.
	Atomic *bool
	// Logger (optional) receives the INFO line of the replica default of Atomic and the lines of the background
	// reconnects. Nil discards the first, and the second go to the logger of the context (the default logger).
	Logger *slog.Logger
	// Tracing (optional) is the tracer provider of the relay. The provider starts the work that it does for itself, off
	// the evaluation that causes it (the try of the transaction), as the root span of a background pass, never as a
	// child of the span of a request. The zero value records nothing.
	Tracing tracing.Providers
	// Now (optional) is the clock of the schedule on which a refused feature (the read of the metadata, the
	// transaction) is tried again, see Status. It is an elapsed-time reading, which a step of the system clock does not
	// move. Nil means [clock.Mono].
	Now func() time.Time
	// Reconnects (optional) counts the background reconnects of the provider. Providers that share one client can share
	// it, so that the counts are those of the connection. Nil means a count of its own: see [Provider.Reconnects].
	Reconnects *ReconnectStats
	// KeyPrefix is the default prefix of the keys. Empty means DefaultKeyPrefix.
	KeyPrefix string
	// MissingKey is what a missing set key means for a segment whose SegmentOptions.MissingKey is empty. Empty means
	// MissingNotMember. Segments that differ in it are served by one provider, in one call.
	MissingKey MissingKey
	// Pipelining is PipeliningAlways (default) or PipeliningAuto: see their documentation.
	Pipelining Pipelining
	// MaxIDBytes is the longest id, in bytes, that the provider looks up. A longer id stays Unknown and is not sent.
	// Zero means DefaultMaxIDBytes.
	MaxIDBytes int
	// Timeout bounds one call, under the deadline of the caller. Zero means DefaultTimeout.
	Timeout time.Duration
	// BlockingPipeline is the number of commands of one call from which valkey-go moves the call to a dedicated
	// connection, where a cancel waits for the connection to close. Zero (default) means never: a call of any size
	// stays on the shared connection. A positive value is valkey-go's own threshold.
	BlockingPipeline int
	// ConnWriteTimeout is the read and write timeout of each connection of the client (valkey-go
	// ClientOption.ConnWriteTimeout). It bounds each command of the connection and the handshake that opens it
	// (valkey-go has no separate handshake timeout; the dial timeout can end the handshake sooner). It also ends the
	// wait of a call behind a peer that stopped reading until the ring of the connection is full, which the call
	// timeout does not. Zero keeps the ConnWriteTimeout of the client option, and when that is zero too uses
	// DefaultConnWriteTimeout(Timeout). Otherwise it is from MinConnWriteTimeout to MaxConnWriteTimeout.
	ConnWriteTimeout time.Duration
	// ConnectTimeout bounds the reconnect that follows a lookup that failed for a store that did not answer or was not
	// reachable: valkey-go opens a lost connection under the context of the lookup, which a lookup timeout shorter than
	// the handshake would cancel for ever, so the provider repeats the lookup once in the background under this bound.
	// [Dial] takes it from the client option (Dialer.Timeout) when zero; [New] cannot see its client and uses the
	// default of valkey-go (DefaultDialTimeout), which the client bounds the handshake with anyway.
	ConnectTimeout time.Duration
	// Retry lets valkey-go send a read again after a network error. Default false: a retry runs behind the call
	// timeout of the provider and sends the lookups twice.
	Retry bool
}

func (o *Options) validate() error {
	if o.Timeout < 0 {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errNegativeTimeout)
	}

	if o.MaxIDBytes < 0 {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errNegativeMaxID)
	}

	switch o.MissingKey {
	case "", MissingUnknown, MissingNotMember:
	default:
		return fmt.Errorf("%w: %w, got %q", ErrInvalidOptions, errInvalidMissing, o.MissingKey)
	}

	for name, seg := range o.Segments {
		if !segment.ValidName(name) {
			return fmt.Errorf("%w: %w: %q", ErrInvalidOptions, errInvalidName, name)
		}

		switch seg.Layout {
		case "", LayoutSet, LayoutKeys:
		default:
			return fmt.Errorf("%w: %q: %w, got %q", ErrInvalidOptions, name, errInvalidLayout, seg.Layout)
		}

		switch seg.MissingKey {
		case "", MissingUnknown, MissingNotMember:
		default:
			return fmt.Errorf("%w: %q: %w, got %q", ErrInvalidOptions, name, errInvalidMissing, seg.MissingKey)
		}
	}

	return nil
}

// validateClient checks the fields that only Dial uses.
func (o *Options) validateClient() error {
	if o.BlockingPipeline < 0 {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errNegativeBlocking)
	}

	if o.ConnWriteTimeout != 0 &&
		(o.ConnWriteTimeout < MinConnWriteTimeout || o.ConnWriteTimeout > MaxConnWriteTimeout) {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errConnWriteTimeout)
	}

	switch o.Pipelining {
	case "", PipeliningAlways, PipeliningAuto:
		return nil
	default:
		return fmt.Errorf("%w: %w, got %q", ErrInvalidOptions, errInvalidPipelining, o.Pipelining)
	}
}
