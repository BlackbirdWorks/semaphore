package redissegment

import (
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// The layouts, the keys and the limits of package redisproto, which the two Redis-protocol providers share.
type (
	// Layout is how the members of a segment are stored.
	Layout = redisproto.Layout
	// MissingKey is what a lookup of a set segment becomes when the key of the set does not exist.
	MissingKey = redisproto.MissingKey
	// SegmentOptions says where the members of one segment are.
	SegmentOptions = redisproto.SegmentOptions
)

const (
	// LayoutSet stores the members in one set (SMISMEMBER).
	LayoutSet = redisproto.LayoutSet
	// LayoutKeys stores one key per member (EXISTS).
	LayoutKeys = redisproto.LayoutKeys

	// MissingUnknown answers Unknown for a missing set key.
	MissingUnknown = redisproto.MissingUnknown
	// MissingNotMember answers NotMember for a missing set key. It is the default.
	MissingNotMember = redisproto.MissingNotMember

	// DefaultTimeout is the per-call timeout when Options.Timeout is zero.
	DefaultTimeout = redisproto.DefaultTimeout
	// DefaultKeyPrefix is the prefix of the keys of the segments when Options.KeyPrefix is empty.
	DefaultKeyPrefix = redisproto.DefaultKeyPrefix
	// DefaultMaxIDBytes is the longest id that is looked up when Options.MaxIDBytes is zero.
	DefaultMaxIDBytes = redisproto.DefaultMaxIDBytes
	// MaxIDsPerCommand is the most ids that one SMISMEMBER (or script) carries.
	MaxIDsPerCommand = redisproto.MaxIDsPerCommand
	// MaxInitProbes is the most namespaces that Init probes.
	MaxInitProbes = redisproto.MaxInitProbes
	// ScanCount is the COUNT hint of each SSCAN page of [Provider.Members].
	ScanCount = redisproto.ScanCount
	// MaxScanPages is the most pages that one scan may take.
	MaxScanPages = redisproto.MaxScanPages
)

// DefaultKey is the key of a segment whose definition names none, see [redisproto.DefaultKey].
func DefaultKey(prefix, name string, layout Layout) string {
	return redisproto.DefaultKey(prefix, name, layout)
}

// MinSocketTimeout is the least positive read, write or dial timeout of a go-redis client that is accepted.
// go-redis runs the handshake that opens a connection (HELLO and the init pipeline) under the read and write
// timeouts, and the dial, TLS handshake included, under the dial timeout, and has no separate handshake
// timeout: the bound is one second so that a value that is accepted does not fail the connection on a link with
// ordinary latency (TLS, another region, a loaded host).
const MinSocketTimeout = time.Second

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
