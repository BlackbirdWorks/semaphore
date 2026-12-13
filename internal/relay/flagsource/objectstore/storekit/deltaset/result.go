package deltaset

import (
	"slices"
	"time"
)

// Reason is why a plan is a full read.
type Reason int

// The reasons.
const (
	// ReasonNone is the reason of a delta.
	ReasonNone Reason = iota
	// ReasonFirst is the first read of a set.
	ReasonFirst
	// ReasonMismatch follows a delta whose count did not agree.
	ReasonMismatch
	// ReasonNoUpdateTime is every pass while a held live item has no update time: such an item is in no delta.
	ReasonNoUpdateTime
	// ReasonBackstop is the unconditional full read every backstop interval.
	ReasonBackstop
	// ReasonReconcile is the full read every reconcile interval in [TombstoneMode].
	ReasonReconcile
	// ReasonNoCount is every pass of a [CountMode] set after a read without a count, until a read with a count arrives:
	// the delta would be read for nothing, so the plan is a full read at once.
	ReasonNoCount
	// ReasonDeltaUnavailable follows a delta that the store could not answer because what it reads a delta from is
	// missing or refused (an index): the file is read in full at once, at every pass, until a delta works again.
	ReasonDeltaUnavailable
	// ReasonLagging is every pass while the last full read was older than the held state (see [Set.Full]): the store
	// is read in full until it has caught up or the stale grace has passed.
	ReasonLagging
)

// String is the name of the reason.
func (r Reason) String() string {
	switch r {
	case ReasonNone:
		return "none"
	case ReasonFirst:
		return "first"
	case ReasonMismatch:
		return "mismatch"
	case ReasonNoUpdateTime:
		return "noUpdateTime"
	case ReasonBackstop:
		return "backstop"
	case ReasonReconcile:
		return "reconcile"
	case ReasonNoCount:
		return "noCount"
	case ReasonDeltaUnavailable:
		return "deltaUnavailable"
	case ReasonLagging:
		return "lagging"
	default:
		return "invalid"
	}
}

// Plan is what the adapter reads in this pass.
type Plan struct {
	// Since is, for a delta, the update time in UTC milliseconds from which items are read (inclusive): the sync mark
	// less the overlap, never below zero.
	Since int64
	// Reason is [ReasonNone] for a delta.
	Reason Reason
	// Full tells to read every item of the file.
	Full bool
}

// Authority says how far a full read can be trusted to be the current state of the store.
type Authority int

const (
	// MayLag is the zero value: the read may come from a replica (or a node that is behind a failover), or the adapter
	// cannot tell. A full read that is older than the held state is then held back, see [Set.Full].
	MayLag Authority = iota
	// Primary says that the read was answered by the primary of the store, or with strongly consistent reads: it is
	// the current state, whatever the versions, and applies at once (a deleted item is gone, a restored store is served).
	// An adapter says it only for a fact it learned in the same read, never for a guess.
	Primary
)

// String is the name of the authority.
func (a Authority) String() string {
	switch a {
	case MayLag:
		return "mayLag"
	case Primary:
		return "primary"
	default:
		return "invalid"
	}
}

// Read is what an adapter read in one pass.
type Read struct {
	// Items are the items read: the whole file for [Set.Full], the items at or after [Plan.Since] for [Set.Delta].
	Items []Item
	// Count is the number of LIVE items the store holds (tombstones are not live), read in the same snapshot as the
	// items where the store allows it. Only used when HasCount is true. An adapter in [CountMode] must supply it with
	// every read, and must fail the pass when the count query fails rather than pass HasCount=false: a read without
	// a count costs a full read at every pass from then on ([ReasonNoCount], [Stats].PassesWithoutCount).
	Count int
	// StoreNow is the time of the store in UTC milliseconds (a database server clock), never the clock of the relay.
	// Only used when HasStoreNow is true. When supplied, an update time more than the overlap past it is a writer
	// error: the item is applied but does not raise the sync mark, and a later item of the same key whose update time
	// is not past it replaces it.
	//
	// An adapter MUST supply it with every read of a store that has a clock: PostgreSQL `clock_timestamp()`, MongoDB
	// `$$NOW`, Redis and Valkey `TIME`, DynamoDB the `Date` header of the response. Without it, one update time far in
	// the future raises the sync mark far ahead, and every later update (and, in [TombstoneMode], every tombstone) is
	// hidden from the deltas until the next full read (the backstop, or the reconcile in [TombstoneMode]); this repeats
	// at every cycle for as long as that item stays in the store, because each full read computes the mark from it
	// again. Nothing but [Stats].StoreNowSupplied being false shows it. A store with no clock at all is the only
	// excuse, and the adapter says so in its documentation.
	StoreNow int64
	// Authority is [Primary] for a full read that came from a primary or was strongly consistent, [MayLag] otherwise.
	// It is only used by [Set.Full].
	Authority Authority
	// Attempts is the number of times the adapter read the whole file for this full read (zero or one: once). A read
	// again is a [Stats].FullRereads.
	Attempts int
	// Inconsistent says that the items of a full read disagree with the members the count was taken from, and
	// stayed so over every read the adapter made: the offset is recorded (deltas keep it) but is not trusted as the
	// state of the store, so a transient disagreement that ends is no change of the offset, and no flap.
	Inconsistent bool
	// HasCount says that Count is supplied.
	HasCount bool
	// HasStoreNow says that StoreNow is supplied.
	HasStoreNow bool
}

// readable splits the items of a read into the ones a set applies and the unreadable ones.
func (r Read) readable() (Read, []Item) {
	var bad []Item

	for _, item := range r.Items {
		if item.Unreadable {
			bad = append(bad, item)
		}
	}

	if len(bad) == 0 {
		return r, nil
	}

	r.Items = slices.DeleteFunc(slices.Clone(r.Items), func(item Item) bool { return item.Unreadable })

	return r, bad
}

// Outcome is the answer of [Set.Delta] and [Set.Full].
type Outcome int

const (
	// Committed means the pass is applied.
	Committed Outcome = iota + 1
	// NeedFull means nothing changed; the next [Set.Plan] is a full read, and the adapter should do it now.
	NeedFull
)

// Transitions are the changes of state one pass made, so that an adapter logs on a change without diffing [Stats].
type Transitions struct {
	// EnteredUnreconciled and LeftUnreconciled: the count of the store started or stopped differing from the live
	// items after a full read.
	EnteredUnreconciled bool
	LeftUnreconciled    bool
	// WithoutUpdateAppeared and WithoutUpdateCleared: the number of held live items without an update time went from
	// zero to non-zero or back.
	WithoutUpdateAppeared bool
	WithoutUpdateCleared  bool
	// FutureAppeared and FutureCleared: the pass saw update times past the store time, or the pass before had and this
	// one has not.
	FutureAppeared bool
	FutureCleared  bool
	// NoCountEntered and NoCountLeft: a [CountMode] set got a read without a count (and plans full reads from now on),
	// or got one with a count again. NoCountEntered is also the only transition a [NeedFull] result carries.
	NoCountEntered bool
	NoCountLeft    bool
	// SpacingStarted and SpacingEnded: the full reads started or stopped being spaced out because the count offset
	// changes at every full read. While they are spaced out, a count mismatch does not force a full read for up to 64
	// passes (the deltas are still applied), so a real hard delete can be served for that long.
	SpacingStarted bool
	SpacingEnded   bool
	// DeltaUnavailableEntered and DeltaUnavailableCleared: [Set.MarkDeltaUnavailable] was called while it was not
	// marked, or a delta committed while it was.
	DeltaUnavailableEntered bool
	DeltaUnavailableCleared bool
	// LaggingEntered and LaggingLeft: a full read older than the held state arrived while none had, or a full read
	// that is not older (or the first one after the grace) arrived while it was.
	LaggingEntered bool
	LaggingLeft    bool
	// StoreNowLost: the pass before carried the store time and this one does not, see [Read.StoreNow].
	StoreNowLost bool
}

// Result is what a pass did.
type Result struct {
	// Outcome is [Committed] or [NeedFull].
	Outcome Outcome
	// FutureItems is the number of items of this pass whose update time is past the store time plus the overlap.
	FutureItems int
	// Transitions are the state changes of this pass.
	Transitions Transitions
	// Changed tells that the live content differs from before the pass: when false the adapter answers not modified
	// without assembling the file again.
	Changed bool
}

// Stats are the counters and the state of a set. Fields marked as a gauge describe the held state now.
type Stats struct {
	// LastFullElapsed is the elapsed mark at which the last committed full read was planned.
	LastFullElapsed time.Duration
	// HighWater is the sync mark in UTC milliseconds: the largest update time of the last full read, raised by deltas.
	HighWater int64
	// PassesWithoutCount counts the reads of a [CountMode] set that had no count.
	PassesWithoutCount int
	// FullPasses and DeltaPasses count committed passes.
	FullPasses  int
	DeltaPasses int
	// FullRereads counts the reads of the whole file that an adapter made again within a full read ([Read.Attempts]).
	FullRereads int
	// ItemsApplied counts items that changed the held state; TombstonesApplied counts the tombstones among them.
	ItemsApplied      int
	TombstonesApplied int
	// CountMismatches counts deltas whose count disagreed and that asked for a full read.
	CountMismatches int
	// PersistentMismatches counts full reads whose count offset differs from the offset of the full read before.
	PersistentMismatches int
	// SuppressedMismatches counts deltas committed despite a count mismatch while full reads are spaced out.
	SuppressedMismatches int
	// FutureItems counts the items seen with an update time past the store time plus the overlap.
	FutureItems int
	// CountOffset is the store count less the live items after the last full read (gauge): zero for a healthy store.
	CountOffset int
	// ItemsWithoutUpdate is the number of held live items without an update time (gauge).
	ItemsWithoutUpdate int
	// HeldTombstones is the number of held tombstones (gauge).
	HeldTombstones int
	// UnreadableItems is the number of keys whose latest item read was unreadable (gauge): a full read counts the ones
	// it found, a delta adds the ones it found and drops the keys it read well or as tombstones. A key deleted with no
	// tombstone leaves at the next full read.
	UnreadableItems int
	// LastFullReason is why the last committed full read was made.
	LastFullReason Reason
	// Unreconciled is true while the count offset is not zero (gauge).
	Unreconciled bool
	// FutureSeen is true when the set holds an item with a future update time at the end of the last pass (gauge).
	FutureSeen bool
	// StoreNowSupplied is true when the last committed pass carried the store time (gauge). False for an adapter
	// that must supply it is the exposure described at [Read.StoreNow].
	StoreNowSupplied bool
	// CountMissing is true while the last read of a [CountMode] set had no count (gauge).
	CountMissing bool
	// DeltaUnavailable is true from [Set.MarkDeltaUnavailable] until the next delta commits (gauge): the store cannot
	// answer a delta, and every pass reads the whole file.
	DeltaUnavailable bool
	// StaleFullReads counts the full reads that were older than the held state and were not taken as the state of the
	// store: a store that keeps rising here is a replica that lags, or one behind a failover.
	StaleFullReads int
	// StaleAccepted counts the episodes that ended by the grace: the store kept answering with older state, which is
	// then served (a store restored on purpose).
	StaleAccepted int
	// Lagging is true from the first full read older than the held state until one that is not, or the grace (gauge).
	Lagging bool
	// Spaced is true while full reads are spaced out because the count offset keeps changing (gauge).
	Spaced bool
}
