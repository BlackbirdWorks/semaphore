package redissegment

import (
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// Layout is how the members of a segment are stored.
type Layout string

const (
	// LayoutSet stores the members in one set. A lookup is SMISMEMBER (Redis 6.2, Valkey 7.2 and later). The
	// lookups of a segment in a call are one SMISMEMBER.
	LayoutSet Layout = "set"
	// LayoutKeys stores one key per member, named <prefix><id>. A lookup is EXISTS.
	LayoutKeys Layout = "keys"
)

// DefaultKey is the key of a segment whose definition names none: <prefix>{<name>} for a set (the name is a hash tag,
// so a temporary key with the same tag lands in the same cluster slot and RENAME works) and <prefix><name>: for the
// keys layout. An empty prefix means [DefaultKeyPrefix]. The providers and the tools that write members use it.
func DefaultKey(prefix, name string, layout Layout) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}

	if layout == LayoutKeys {
		return prefix + name + ":"
	}

	return prefix + "{" + name + "}"
}

// MissingKey is what a lookup of a set segment becomes when the key of the set does not exist.
type MissingKey string

const (
	// MissingUnknown answers Unknown: the segment is not loaded, and the engine applies the failure policy to it. It
	// is an opt-in, fail-closed. An empty set does not exist in Valkey, so an emptied segment is also Unknown.
	MissingUnknown MissingKey = "unknown"
	// MissingNotMember answers NotMember: a missing key is an empty segment. It is the default and saves the EXISTS
	// command.
	MissingNotMember MissingKey = "notMember"
)

const (
	// DefaultTimeout is the per-call timeout when Options.Timeout is zero.
	DefaultTimeout = 100 * time.Millisecond
	// DefaultKeyPrefix is the prefix of the keys of the segments when Options.KeyPrefix is empty.
	DefaultKeyPrefix = "semaphore:segment:"
	// DefaultMaxIDBytes is the longest id that is looked up when Options.MaxIDBytes is zero.
	DefaultMaxIDBytes = 512
	// MaxIDsPerCommand is the most ids that one SMISMEMBER (or script) carries: a segment with more ids in a call is
	// several commands in the same pipeline.
	MaxIDsPerCommand = 1000
	// MinSocketTimeout is the least positive read, write or dial timeout of a go-redis client that is accepted.
	// go-redis runs the handshake that opens a connection (HELLO and the init pipeline) under the read and write
	// timeouts, and the dial, TLS handshake included, under the dial timeout, and has no separate handshake
	// timeout: the bound is one second so that a value that is accepted does not fail the connection on a link with
	// ordinary latency (TLS, another region, a loaded host).
	MinSocketTimeout = time.Second
)

// SegmentOptions says where the members of one segment are.
type SegmentOptions struct {
	// Layout is LayoutSet (default) or LayoutKeys.
	Layout Layout
	// Key is the key of the set (LayoutSet) or the prefix of the member keys (LayoutKeys). Empty means
	// <KeyPrefix>{<name>} for a set (the name is a hash tag, so a temporary key named with the same tag lands in
	// the same cluster slot and RENAME works) and <KeyPrefix><name>: for keys.
	Key string
	// VersionKey (optional) is the key that holds the version of the segment: a string that the writer of the members
	// changes whenever it changes them. [Provider.Version] reads it with GET; a missing key is the fixed version
	// [segment.AbsentVersion], not an error. Without it Version fails with [ErrNoVersionKey].
	VersionKey string
	// Snapshot makes Init probe the commands of the snapshot mode on this segment: SSCAN of the set, and GET of the
	// version key when there is one. A user that may only run the lookup commands then fails at the start, with an
	// error that names the command, not at the first pull.
	Snapshot bool
}

// Options configures a Provider.
type Options struct {
	// Segments maps a segment name to where its members are. A lookup of a segment that is not here stays Unknown:
	// a flag can never choose a key.
	Segments map[string]SegmentOptions
	// Observer (optional) receives one Observation per call, except for a call with no lookup and a call after
	// Shutdown.
	Observer Observer
	// Atomic sets the atomic existence check: the EXISTS of the key of a set and its SMISMEMBER run in one
	// MULTI/EXEC, so a set that is created or deleted while the call runs is seen whole or not at all. Nil means on.
	// False sends the two commands in one pipeline without a transaction: a set that is created between them is
	// answered as a non-member, which matches no state of the set, and the resolver may cache the answer. The check
	// applies only to MissingUnknown (MissingNotMember has no key check) and to the set layout. It needs the
	// MULTI and EXEC commands (an ACL user needs +multi +exec); on a cluster each set is a transaction of its
	// own, so a call with several sets is one round trip for each set, at most eight at the same time. A client
	// without a TxPipelined method gets no check: [Provider.AtomicExistence] says so.
	Atomic *bool
	// KeyPrefix is the default prefix of the keys. Empty means DefaultKeyPrefix.
	KeyPrefix string
	// MissingKey is what a missing set key means. Empty means MissingNotMember.
	MissingKey MissingKey
	// MaxIDBytes is the longest id, in bytes, that the provider looks up. A longer id stays Unknown, is not sent to
	// the store and is counted in Observation.Oversized. Zero means DefaultMaxIDBytes.
	MaxIDBytes int
	// Timeout bounds one call, under the deadline of the caller. Zero means DefaultTimeout.
	Timeout time.Duration
	// Script makes the atomic check one Lua script (EVALSHA, with EVAL as the fallback) instead of MULTI/EXEC: all
	// the ids of a set go in one script, whatever their number (the limit of MaxIDsPerCommand does not apply), and
	// a cluster call is still one pipeline. It needs the permission to run the script commands. It has no effect
	// when Atomic is false or MissingKey is not MissingUnknown (no existence check is sent then).
	Script bool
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
	}

	return nil
}
