package dynamosegment

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

// The observability types are the ones of package segmentcall, which the Redis providers share too, so one metrics
// wiring serves all of them.
type (
	// Class is the kind of failure of a call.
	Class = segmentcall.Class
	// Observation describes one call of Contains.
	Observation = segmentcall.Observation
	// Observer receives one Observation per call of Contains that reached the provider.
	Observer = segmentcall.Observer
	// Counters is an Observer that counts with atomics.
	Counters = segmentcall.Counters
	// MissingKey is what a lookup of a segment with no metadata item and no member becomes.
	MissingKey = segment.MissingKey
	// Layout is how the members of a segment are stored.
	Layout = segment.Layout
)

// The classes and the missing key modes, as in package segmentcall.
const (
	ClassNone        = segmentcall.ClassNone
	ClassCanceled    = segmentcall.ClassCanceled
	ClassTimeout     = segmentcall.ClassTimeout
	ClassUnavailable = segmentcall.ClassUnavailable
	ClassServer      = segmentcall.ClassServer
	ClassProtocol    = segmentcall.ClassProtocol

	LayoutSet  = segment.LayoutSet
	LayoutKeys = segment.LayoutKeys

	MissingUnknown   = segment.MissingUnknown
	MissingNotMember = segment.MissingNotMember
)

const (
	// DefaultTimeout is the per-call timeout when Options.Timeout is zero.
	DefaultTimeout = time.Second
	// DefaultLookupTimeout is the timeout of the requests of a lookup when Options.LookupTimeout is zero, as on Valkey.
	DefaultLookupTimeout = 100 * time.Millisecond
	// MaxUnprocessedRounds is how many times in one call the keys that DynamoDB left unprocessed are asked again.
	MaxUnprocessedRounds = 2
	// MaxParallelChunks is how many BatchGetItem requests of one call are in flight at once (a call that asks for more
	// than 100 distinct keys sends one request for each 100 keys).
	MaxParallelChunks = 4
	// UnprocessedBackoff is the wait before the first re-ask of unprocessed keys; each further re-ask doubles it. The
	// wait is scaled by a jitter and ended by the deadline of the call.
	UnprocessedBackoff = 25 * time.Millisecond
	// DefaultAcceleratedItemTTL is the item TTL of a DAX cluster when none is set (the default of DAX).
	DefaultAcceleratedItemTTL = 5 * time.Minute
	// AcceleratorConnectBound is how long the client of a cluster may stay unbuilt before that counts as a failure
	// (class timeout): the default start timeout of the relay.
	AcceleratorConnectBound = time.Minute
	// AcceleratedLagAllowance is the fixed part of the margin of the DAX window, see [AcceleratedWindow].
	AcceleratedLagAllowance = 5 * time.Second
	// DefaultMetaInterval is the interval of the metadata read when Options.MetaInterval is zero.
	DefaultMetaInterval = 5 * time.Second
)

// SegmentOptions says where the members of one segment are.
type SegmentOptions struct {
	// Layout is [LayoutKeys] (default): one item for each member, the member in the partition key, a lookup is a read by
	// the full primary key; or [LayoutSet]: the ids are one String Set in one item (at most 400 KB), a lookup reads the
	// item and tests the set. The snapshot mode and the hold of a small set need [LayoutSet].
	Layout Layout
	// MissingKey is what a set segment that has no item becomes: empty means the MissingKey of the options, and then
	// notMember. It is a property of the segment: segments that differ in it are served by one provider.
	MissingKey MissingKey
	// VersionKey (optional) is the partition key of the item (sort key "meta") whose attribute version is the version of
	// the segment: it wins over the metadata of the writer. A missing item is the fixed version [segment.AbsentVersion].
	VersionKey string
	// MetaVersion makes Version follow the metadata item of the writer: it is set for a snapshot segment, and for a
	// lookup segment with a cache, whose definition declares no version.
	MetaVersion bool
}

// Options configures a [Provider].
type Options struct {
	// Accelerated (optional) is the client of a DAX cluster: the lookups of the members of a segment that is not in its
	// consistent window are read through it (eventually consistent, served by its item cache). The metadata, the
	// version, the snapshot and the lookups of a segment in its window use the plain client. A failure of the
	// accelerated client is a failure of the lookup: there is no fallback to the plain client. Not with ConsistentRead.
	Accelerated Client
	// Observer receives the outcome of each call of Contains; nil for none.
	Observer Observer
	// AcceleratorStats (optional) keeps the counters and the state of the DAX client. A connection passes the same
	// value to the providers of all its generations, so its counts do not restart with a generation; nil makes the
	// provider keep its own. Only with Accelerated.
	AcceleratorStats *Accelerator
	// Segments are the segments of the connection, by name.
	Segments map[string]SegmentOptions
	// Now (optional) is the clock of the consistent window; nil means the monotonic reading of the clock package.
	Now func() time.Time
	// Wait (optional) waits for a duration or for the end of the context before a re-ask of unprocessed keys; nil means
	// [ctxwait.Sleep].
	Wait func(ctx context.Context, d time.Duration) error
	// Jitter (optional) is the draw in [0, 1) that scales that wait; nil means the random source of the system.
	Jitter func() float64
	// MissingKey is what a set segment that has no item becomes (an empty set has none) when its SegmentOptions say
	// nothing: empty means notMember.
	MissingKey MissingKey
	// Table is the table of the connection (the table of the flags too). It is required.
	Table string
	// Timeout bounds one call of the provider, retries of the client included; zero means [DefaultTimeout].
	Timeout time.Duration
	// LookupTimeout bounds the requests of one call of Contains (the lookups of an evaluation), the wait for the
	// re-asks included; it ends as [ClassTimeout]. Zero means [DefaultLookupTimeout]. Timeout bounds the other calls
	// (metadata, version, members).
	LookupTimeout time.Duration
	// MaxIDBytes is the longest id that is looked up; zero or more than [dynamoproto.MaxIDBytes] means that limit. A
	// longer id is Unknown and counted as Oversized.
	MaxIDBytes int
	// MetaInterval is the interval at which the metadata of the segments is read. After a followed version changed, the
	// lookups of that segment read with a consistent read for one such interval (see the package documentation); zero
	// means [DefaultMetaInterval].
	MetaInterval time.Duration
	// AcceleratedItemTTL is the item TTL of the DAX cluster: the consistent window of a segment whose version changed
	// lasts [AcceleratedWindow] of it, because the cluster may still hold the old items or their absence. Zero means
	// [DefaultAcceleratedItemTTL]. Only with Accelerated.
	AcceleratedItemTTL time.Duration
	// ConsistentRead makes the reads of the lookups and of the metadata strongly consistent: twice the cost of an
	// eventually consistent read, and an answer that is never older than the last write (an eventually consistent read
	// is normally less than a second behind).
	ConsistentRead bool
}

func (s *SegmentOptions) validate(name string) error {
	if s.Layout != "" && s.Layout != LayoutSet && s.Layout != LayoutKeys {
		return fmt.Errorf("%w: segment %q: layout must be set or keys", ErrInvalidOptions, name)
	}

	if s.MissingKey != "" && s.MissingKey != MissingNotMember && s.MissingKey != MissingUnknown {
		return fmt.Errorf("%w: segment %q: missing key must be unknown or notMember", ErrInvalidOptions, name)
	}

	return nil
}

func (o *Options) validate() error {
	for name := range o.Segments {
		err := dynamoproto.CheckName(name)
		if err != nil {
			return fmt.Errorf("%w: segment %q: %w", ErrInvalidOptions, name, err)
		}
	}

	for name, seg := range o.Segments {
		err := seg.validate(name)
		if err != nil {
			return err
		}
	}

	switch {
	case o.Table == "":
		return fmt.Errorf("%w: no table", ErrInvalidOptions)
	case o.MissingKey != "" && o.MissingKey != MissingNotMember && o.MissingKey != MissingUnknown:
		return fmt.Errorf("%w: missing key must be unknown or notMember", ErrInvalidOptions)
	case o.Timeout < 0, o.MaxIDBytes < 0, o.MetaInterval < 0, o.LookupTimeout < 0:
		return fmt.Errorf("%w: a negative timeout, interval or size", ErrInvalidOptions)
	}

	return o.validateAccelerated()
}

// validateAccelerated checks the settings of the DAX client.
func (o *Options) validateAccelerated() error {
	switch {
	case o.Accelerated != nil && o.ConsistentRead:
		return fmt.Errorf("%w: a DAX client with consistent reads: DAX never serves a consistent read",
			ErrInvalidOptions)
	case o.AcceleratedItemTTL < 0:
		return fmt.Errorf("%w: a negative item TTL", ErrInvalidOptions)
	}

	return nil
}

// AcceleratedWindow is how long the lookups of a segment read the table after its followed version changed, with DAX:
//
//	max(interval, itemTTL) + interval + AcceleratedLagAllowance
//
// The window starts when the relay observes the new version (O), never before the writer raised it (W1, W1 <= O). A
// miss in DAX reads the table eventually consistent, so a fill made at W0 + L (W0 the write of the member, L the
// lag of the replica, normally under a second, with no bound from the service) can hold the item from before the
// change, and DAX keeps it for a full item TTL: until W0 + L + itemTTL. The window ends at O + max(interval,
// itemTTL) >= W1 + itemTTL, so without a margin the span after the window that a stale fill can still be served is
// L - (W1 - W0) - (O - W1), up to L. The margin is one metadata interval (the poll that finds the change may itself
// be late by one interval, and a writer may raise the version one interval after the member) plus
// [AcceleratedLagAllowance] for the replica lag and for clocks that run apart. With the defaults (5 s interval, 5
// min TTL) the window is 5 min 10 s. It is not configurable: a smaller margin has no use.
func AcceleratedWindow(interval, itemTTL time.Duration) time.Duration {
	interval = cmp.Or(interval, DefaultMetaInterval)
	itemTTL = cmp.Or(itemTTL, DefaultAcceleratedItemTTL)

	return max(interval, itemTTL) + interval + AcceleratedLagAllowance
}
