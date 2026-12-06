package deltaset

import "time"

// Reason is why a plan is a full read.
type Reason int

// The reasons.
const (
	// ReasonNone is the reason of a delta.
	ReasonNone Reason = iota
	// ReasonFirst is the first read of a set.
	ReasonFirst
	// ReasonMismatch follows a delta whose count did not agree, or a delta that had no count in count mode.
	ReasonMismatch
	// ReasonNoUpdateTime is every pass while a held live item has no update time: such an item is in no delta.
	ReasonNoUpdateTime
	// ReasonBackstop is the unconditional full read every backstop interval.
	ReasonBackstop
	// ReasonReconcile is the full read every reconcile interval in [TombstoneMode].
	ReasonReconcile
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

// Read is what an adapter read in one pass.
type Read struct {
	// Items are the items read: the whole file for [Set.Full], the items at or after [Plan.Since] for [Set.Delta].
	Items []Item
	// Count is the number of LIVE items the store holds (tombstones are not live), read in the same snapshot as the
	// items where the store allows it. Only used when HasCount is true. An adapter in [CountMode] must supply it with
	// every delta; a delta without one makes the next pass a full read.
	Count int
	// StoreNow is the time of the store in UTC milliseconds (a database server clock), never the clock of the relay.
	// Only used when HasStoreNow is true. When supplied, an update time more than the overlap past it is a writer
	// error: the item is applied but does not raise the sync mark.
	StoreNow int64
	// HasCount says that Count is supplied.
	HasCount bool
	// HasStoreNow says that StoreNow is supplied.
	HasStoreNow bool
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
}

// Result is what a pass did.
type Result struct {
	// Transitions are the state changes of this pass.
	Transitions Transitions
	// FutureItems is the number of items of this pass whose update time is past the store time plus the overlap.
	FutureItems int
	// Outcome is [Committed] or [NeedFull].
	Outcome Outcome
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
	// FullPasses and DeltaPasses count committed passes.
	FullPasses  int
	DeltaPasses int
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
	// LastFullReason is why the last committed full read was made.
	LastFullReason Reason
	// Unreconciled is true while the count offset is not zero (gauge).
	Unreconciled bool
	// FutureSeen is true when the last pass saw a future update time (gauge).
	FutureSeen bool
}
