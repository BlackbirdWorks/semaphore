package redissegment

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

const (
	// LayoutSet stores the members in one set (SMISMEMBER).
	LayoutSet = segment.LayoutSet
	// LayoutKeys stores one key per member (EXISTS).
	LayoutKeys = segment.LayoutKeys

	// MissingUnknown answers Unknown for a missing set key.
	MissingUnknown = segment.MissingUnknown
	// MissingNotMember answers NotMember for a missing set key. It is the default.
	MissingNotMember = segment.MissingNotMember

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

// MinSocketTimeout is the least positive read, write or dial timeout of a go-redis client that is accepted (see
// [redisproto.MinSocketTimeout]).
const MinSocketTimeout = redisproto.MinSocketTimeout

const (
	_ Deployment = iota
	// DeploymentStandalone is one server.
	DeploymentStandalone
	// DeploymentSentinel is a failover set that go-redis reaches through sentinels. The provider treats it as one
	// server: the client follows the primary.
	DeploymentSentinel
	// DeploymentCluster is a cluster: a transaction is one key, so each set is a transaction of its own.
	DeploymentCluster
)

// The layouts, the keys and the limits of package redisproto, which the two Redis-protocol providers share.
type (
	// Layout is how the members of a segment are stored.
	Layout = segment.Layout
	// MissingKey is what a lookup of a set segment becomes when the key of the set does not exist.
	MissingKey = segment.MissingKey
	// SegmentOptions says where the members of one segment are.
	SegmentOptions = redisproto.SegmentOptions
)

// Deployment is how the Redis servers behind the client are deployed. The zero value means that the caller did not
// state it: New refuses it, as it cannot tell a cluster client from a node client.
type Deployment uint8

// PrimaryFinder is what a cluster client of go-redis gives to find the primary of a key.
type PrimaryFinder interface {
	MasterForKey(ctx context.Context, key string) (*redis.Client, error)
}

// SocketTimeouts are the timeouts that a go-redis client reports for its connections, as [Options.Sockets] checks them.
type SocketTimeouts struct {
	// ContextTimeoutEnabled is the setting of the client of the same name.
	ContextTimeoutEnabled bool
	// Read, Write and Dial are the timeouts of the client, as the client reports them.
	Read, Write, Dial time.Duration
}

// Options configures a Provider.
type Options struct {
	// Primaries (optional) finds the primary of a key. With it, every read of a snapshot goes to the primary of the
	// slot of its key, as a cluster client may route a read to a replica. Set it for DeploymentCluster, with the
	// cluster client.
	Primaries PrimaryFinder
	// Node (optional) is the node client behind the client, for DeploymentStandalone and DeploymentSentinel. With it,
	// all pages of a snapshot scan are read on one connection of its pool, so a connection that is replaced between two
	// pages ends the scan: its cursor means nothing to another server. [Dial] and [Universal.Describe] set it. Without
	// it a *redis.Client passed as the client is used the same way, and the pages of any other client go out on whatever
	// connection its pool gives. A cluster needs no Node: the node
	// client of the primary comes from Primaries.
	Node *redis.Client
	// Sockets (optional) is what the client reports of its timeouts. With it, New refuses a client that ignores the
	// deadline of the context or has a socket timeout that is negative or too short, see [MinSocketTimeout]. Nil
	// means no check: the caller made the client.
	Sockets *SocketTimeouts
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
	// own, so a call with several sets is one round trip for each set, at most eight at the same time. Without
	// the check [Provider.AtomicExistence] says so.
	Atomic *bool
	// KeyPrefix is the default prefix of the keys. Empty means DefaultKeyPrefix.
	KeyPrefix string
	// MissingKey is what a missing set key means for a segment whose SegmentOptions.MissingKey is empty. Empty means
	// MissingNotMember. Segments that differ in it are served by one provider, in one call.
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
	// Deployment is how the client is deployed, and it must be set: New refuses the zero value with ErrInvalidOptions,
	// as it cannot tell a cluster client from a node client. A caller that makes its own cluster client sets
	// DeploymentCluster and Primaries; any other client sets DeploymentStandalone or DeploymentSentinel. [Dial] and
	// [Universal.Describe] set it, and New refuses DeploymentCluster without Primaries and Primaries without it.
	Deployment Deployment
}

// DefaultKey is the key of a segment whose definition names none, see [redisproto.DefaultKey].
func DefaultKey(prefix, name string, layout Layout) string {
	return redisproto.DefaultKey(prefix, name, layout)
}

func (o *Options) validateDeployment() error {
	if o.Deployment < DeploymentStandalone || o.Deployment > DeploymentCluster {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errDeploymentUnset)
	}

	if (o.Deployment == DeploymentCluster) != (o.Primaries != nil) {
		return fmt.Errorf("%w: %w", ErrInvalidOptions, errDeploymentPrimaries)
	}

	return nil
}

func (o *Options) validate() error {
	err := o.validateDeployment()
	if err != nil {
		return err
	}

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

		switch seg.MissingKey {
		case "", MissingUnknown, MissingNotMember:
		default:
			return fmt.Errorf("%w: %q: %w, got %q", ErrInvalidOptions, name, errInvalidMissing, seg.MissingKey)
		}

		switch seg.Layout {
		case "", LayoutSet, LayoutKeys:
		default:
			return fmt.Errorf("%w: %q: %w, got %q", ErrInvalidOptions, name, errInvalidLayout, seg.Layout)
		}
	}

	return nil
}
