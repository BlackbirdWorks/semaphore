package dynamosegment

import (
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// The observability types are the ones of package redisproto, which the Redis providers share too, so one metrics
// wiring serves all of them.
type (
	// Class is the kind of failure of a call.
	Class = redisproto.Class
	// Observation describes one call of Contains.
	Observation = redisproto.Observation
	// Observer receives one Observation per call of Contains that reached the provider.
	Observer = redisproto.Observer
	// Counters is an Observer that counts with atomics.
	Counters = redisproto.Counters
	// MissingKey is what a lookup of a segment with no metadata item and no member becomes.
	MissingKey = redisproto.MissingKey
	// Layout is how the members of a segment are stored.
	Layout = redisproto.Layout
)

// The classes and the missing key modes, as in package redisproto.
const (
	ClassNone        = redisproto.ClassNone
	ClassCanceled    = redisproto.ClassCanceled
	ClassTimeout     = redisproto.ClassTimeout
	ClassUnavailable = redisproto.ClassUnavailable
	ClassServer      = redisproto.ClassServer
	ClassProtocol    = redisproto.ClassProtocol

	LayoutSet  = redisproto.LayoutSet
	LayoutKeys = redisproto.LayoutKeys

	MissingUnknown   = redisproto.MissingUnknown
	MissingNotMember = redisproto.MissingNotMember
)

const (
	// DefaultTimeout is the per-call timeout when Options.Timeout is zero.
	DefaultTimeout = time.Second
	// DefaultMetaInterval is how old the held metadata of a segment may be before a call of Contains reads it again, when
	// Options.MetaInterval is zero. It is the bound of the staleness after a switch of the generation.
	DefaultMetaInterval = 5 * time.Second
	// DefaultHoldLimit is the default of SegmentOptions.HoldLimit: the default maxEntries of the cache of a segment.
	DefaultHoldLimit = 10_000
	// MaxUnprocessedRounds is how many times in one call the keys that DynamoDB left unprocessed are asked again.
	MaxUnprocessedRounds = 2
)

// SegmentOptions says where the members of one segment are.
type SegmentOptions struct {
	// Layout is [LayoutKeys] (default): one item per member, a lookup is a read by the full primary key; or [LayoutSet]:
	// the ids are one String Set in one item (at most 400 KB), a lookup reads the item and tests the set. The snapshot
	// mode needs [LayoutSet].
	Layout Layout
	// VersionKey (optional) is the partition key of the item (sort key "meta") whose attribute version is the version of
	// the segment: it wins over the metadata of the writer. A missing item is the fixed version [segment.AbsentVersion].
	VersionKey string
	// HoldLimit is the most members that the resolver holds whole for the segment (its maxEntries): the count of a keys
	// segment with no count of the writer stops one past it. Zero means [DefaultHoldLimit].
	HoldLimit int
	// MetaVersion makes Version follow the metadata item of the writer: it is set for a snapshot segment whose
	// definition declares no version.
	MetaVersion bool
}

// Options configures a [Provider].
type Options struct {
	// Segments are the segments of the connection, by name.
	Segments map[string]SegmentOptions
	// Observer receives the outcome of each call of Contains; nil for none.
	Observer Observer
	// Table is the table of the connection (the table of the flags too). It is required.
	Table string
	// MissingKey is what an id that is no member of a segment with no metadata item becomes; empty means notMember.
	MissingKey MissingKey
	// Timeout bounds one call of the provider, retries of the client included; zero means [DefaultTimeout].
	Timeout time.Duration
	// MetaInterval is the age after which a call of Contains reads the metadata of a segment again; zero means
	// [DefaultMetaInterval].
	MetaInterval time.Duration
	// MaxIDBytes is the longest id that is looked up; zero or more than [dynamoproto.MaxIDBytes] means that limit. A
	// longer id is Unknown and counted as Oversized.
	MaxIDBytes int
	// ConsistentRead makes the reads of the lookups and of the metadata strongly consistent: twice the cost of an
	// eventually consistent read, and an answer that is never older than the last write (an eventually consistent read
	// is normally less than a second behind).
	ConsistentRead bool
}

func (o *Options) validate() error {
	for name := range o.Segments {
		err := dynamoproto.CheckName(name)
		if err != nil {
			return fmt.Errorf("%w: segment %q: %w", ErrInvalidOptions, name, err)
		}
	}

	for name, seg := range o.Segments {
		if seg.Layout != "" && seg.Layout != LayoutSet && seg.Layout != LayoutKeys {
			return fmt.Errorf("%w: segment %q: layout must be set or keys", ErrInvalidOptions, name)
		}
	}

	switch {
	case o.Table == "":
		return fmt.Errorf("%w: no table", ErrInvalidOptions)
	case o.MissingKey != "" && o.MissingKey != MissingNotMember && o.MissingKey != MissingUnknown:
		return fmt.Errorf("%w: missing key must be unknown or notMember", ErrInvalidOptions)
	case o.Timeout < 0, o.MetaInterval < 0, o.MaxIDBytes < 0:
		return fmt.Errorf("%w: a negative timeout, interval or size", ErrInvalidOptions)
	}

	return nil
}
