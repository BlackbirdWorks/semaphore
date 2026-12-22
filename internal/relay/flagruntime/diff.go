package flagruntime

import (
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Change tells what changed in one flag set. It is emitted once per rebuilt flag set after a swap.
type Change struct {
	// Diff lists the flags added, deleted and updated. A flag whose pointer is the same in both flag sets is not
	// listed, so an unchanged flag costs nothing.
	Diff notifier.DiffCache
	// Config names the configuration the change leads to; nil when it is not known.
	Config *ConfigIdentity
	// FlagSet is the name of the flag set.
	FlagSet string
	// Generation is the generation of the swap that produced the last of the coalesced changes.
	Generation uint64
	// Snapshot is the snapshot number of that swap.
	Snapshot uint64
	// Removed says that the flag set was withdrawn: every flag of the diff is deleted.
	Removed bool
}

// ConfigIdentity names the configuration of a flag set: what a change notification tells a client, so that a replica
// can tell whether it serves that configuration.
type ConfigIdentity struct {
	// ModifiedAt is the date of the configuration ([Runtime.ConfigDate]), zero when the manifest has none.
	ModifiedAt time.Time
	// ETag is the identity of the content of the flag set ([FlagSet.ConfigETag]).
	ETag string
	// Stamp names the scheduled steps that had taken effect when the change was made ([FlagSet.Stamp]), empty for none.
	Stamp string
}

// Rebuilt is a flag set that has a new pointer in a [Built]. Old is nil for a new flag set, and New is a
// withdrawn flag set (no flags) for a removed one.
type Rebuilt struct {
	Old  *FlagSet
	New  *FlagSet
	Name string
}

// flagState is the state of one flag before and after a change; nil means absent.
type flagState struct {
	before, after flagdef.Flag
}

// reevaluated is the "after" of a flag whose definition did not change but whose segments did: it is another value
// than the flag, so the change is not dropped when changes are composed, and it is the flag when it is encoded.
type reevaluated struct {
	flagdef.Flag

	// set and key resolve the in-process form lazily when InProcessForm is called, so computing a diff never triggers
	// segment inlining on an HTTP-only relay.
	set *FlagSet
	key string
	sig uint64
}

// flagIdentity is a flag and the signature of its segments: what two sides of a change have to share to be the same.
type flagIdentity struct {
	flag flagdef.Flag
	sig  uint64
}

// flagStates tracks, per flag key, the state before the first change and after the last one.
type flagStates map[string]flagState

// diffFlagSets compares two flag sets by flag pointer. old is nil for a new flag set; a withdrawn flag set has
// no flags.
func diffFlagSets(oldSet, newSet *FlagSet) notifier.DiffCache {
	diff := notifier.DiffCache{
		Added:   map[string]flagdef.Flag{},
		Deleted: map[string]flagdef.Flag{},
		Updated: map[string]notifier.DiffUpdated{},
	}

	var oldFlags, newFlags map[string]*flagdef.InternalFlag

	if oldSet != nil {
		oldFlags = oldSet.Flags
	}

	if newSet != nil {
		newFlags = newSet.Flags
	}

	sets := [2]*FlagSet{oldSet, newSet}

	for key, now := range newFlags {
		before, ok := oldFlags[key]

		switch {
		case !ok:
			addSigned(diff.Added, key, now, newSet)
		case before != now:
			setUpdated(diff.Updated, key, before, now, sets)
		}
	}

	// a flag that is the same but uses a segment whose members or definition changed (or whose segment source was
	// attached or detached) is updated: its evaluations changed. A flag with no signature has signature zero, so the
	// two directions are compared. Only the flags that use segments are looked at.
	updateReevaluated(&diff, oldSet, newSet, oldFlags, newFlags)

	for key, before := range oldFlags {
		if _, ok := newFlags[key]; !ok {
			addSigned(diff.Deleted, key, before, oldSet)
		}
	}

	return diff
}

// refusedSignature tells whether the configuration route refuses the flag to in-process clients (its rules name a
// segment in the flag set, or it holds an integer outside the 32-bit range), the signature of the segments it uses and
// the reason of the refusal. A flag set with no segment source has no signature (zero), but a flag that names a segment
// there is still one that uses segments: the configuration route refuses it, so the notice does as well. A flag
// refused for a number has signature zero: its definition is all that decides it.
func (f *FlagSet) refusedSignature(key string) (uint64, bool) {
	if !f.hasInProcessForm(key) {
		return 0, false
	}

	return f.flagSigs[key], true
}

// setUpdated records the update of a flag: a side that uses segments carries the signature of its segments, so that it
// is shown in its refused form in a change notice (see [reevaluated.InProcessForm]) and two sides compare the same way
// as the sides of a re-evaluation; a side that uses none is the flag itself. sets are the old and the new flag set.
func setUpdated(
	into map[string]notifier.DiffUpdated, key string, before, after *flagdef.InternalFlag, sets [2]*FlagSet,
) {
	update := notifier.DiffUpdated{Before: before, After: after}

	if sig, ok := sets[0].refusedSignature(key); ok {
		update.Before = reevaluated{Flag: before, sig: sig, set: sets[0], key: key}
	}

	if sig, ok := sets[1].refusedSignature(key); ok {
		update.After = reevaluated{Flag: after, sig: sig, set: sets[1], key: key}
	}

	into[key] = update
}

// addSigned records the flag as a side of an added or deleted change: a flag that uses segments carries the signature
// of its segments, so that a flag that is removed and restored with the same segments composes to no change. A flag
// that uses no segment is the flag itself.
func addSigned(into map[string]flagdef.Flag, key string, flag *flagdef.InternalFlag, set *FlagSet) {
	if sig, ok := set.refusedSignature(key); ok {
		into[key] = reevaluated{Flag: flag, sig: sig, set: set, key: key}

		return
	}

	into[key] = flag
}

// updateReevaluated adds, for the flags that are the same in both flag sets and whose segment signature differs, an
// update whose two sides carry the signature, so that composing changes can tell a revert from a change.
func updateReevaluated(
	diff *notifier.DiffCache, oldSet, newSet *FlagSet, oldFlags, newFlags map[string]*flagdef.InternalFlag,
) {
	var oldSigs, newSigs map[string]uint64

	if oldSet != nil {
		oldSigs = oldSet.flagSigs
	}

	if newSet != nil {
		newSigs = newSet.flagSigs
	}

	check := func(key string) {
		before, ok := oldFlags[key]
		if !ok || before != newFlags[key] || oldSigs[key] == newSigs[key] {
			return
		}

		diff.Updated[key] = notifier.DiffUpdated{
			Before: reevaluated{Flag: before, sig: oldSigs[key], set: oldSet, key: key},
			After:  reevaluated{Flag: before, sig: newSigs[key], set: newSet, key: key},
		}
	}

	for key := range newSigs {
		check(key)
	}

	for key := range oldSigs {
		if _, seen := newSigs[key]; !seen {
			check(key)
		}
	}
}

// Internal returns the flag itself, so that a notifier reads it (its editor, its changes).
func (r reevaluated) Internal() *flagdef.InternalFlag {
	//nolint:errcheck // optional extraction; zero value indicates absent or non-matching type
	internal, _ := r.Flag.(*flagdef.InternalFlag)

	return internal
}

// InProcessForm is the flag in its refused form when the configuration route refuses it: it uses segments, whose rules
// the evaluator of an in-process provider cannot run, or it holds an integer that a client built for 32 bits reads
// wrongly.
func (r reevaluated) InProcessForm() (*flagdef.InternalFlag, bool) {
	internal := r.Internal()
	if internal == nil {
		return nil, false
	}

	form := r.set.inProcessFormOf(r.key)
	if !form.active() {
		return nil, false
	}

	return form.served(internal), true
}

// MarshalJSON encodes the flag.
func (r reevaluated) MarshalJSON() ([]byte, error) {
	data, err := json.Marshal(r.Flag, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the flag: %w", err)
	}

	return data, nil
}

// sameFlag says whether two sides of a change are the same flag with the same segments: the same flag pointer and the
// same signature, whatever wraps them.
func sameFlag(left, right flagdef.Flag) bool {
	return identityOf(left) == identityOf(right)
}

func identityOf(flag flagdef.Flag) flagIdentity {
	if wrapped, ok := flag.(reevaluated); ok {
		return flagIdentity{flag: wrapped.Flag, sig: wrapped.sig}
	}

	return flagIdentity{flag: flag}
}

// apply merges a diff that happens after the changes seen so far.
func (states flagStates) apply(diff *notifier.DiffCache) {
	for key, fl := range diff.Added {
		states.set(key, nil, fl)
	}

	for key, fl := range diff.Deleted {
		states.set(key, fl, nil)
	}

	for key, update := range diff.Updated {
		states.set(key, update.Before, update.After)
	}
}

func (states flagStates) set(key string, before, after flagdef.Flag) {
	cur, seen := states[key]
	if !seen {
		cur.before = before
	}

	cur.after = after
	states[key] = cur
}

// diff classifies the net change of every key; a key that ends as it began is dropped.
func (states flagStates) diff() notifier.DiffCache {
	out := notifier.DiffCache{
		Added:   map[string]flagdef.Flag{},
		Deleted: map[string]flagdef.Flag{},
		Updated: map[string]notifier.DiffUpdated{},
	}

	for key, cur := range states {
		switch {
		case cur.before == nil && cur.after == nil:
		case cur.before == nil:
			out.Added[key] = cur.after
		case cur.after == nil:
			out.Deleted[key] = cur.before
		case !sameFlag(cur.before, cur.after):
			out.Updated[key] = notifier.DiffUpdated{Before: cur.before, After: cur.after}
		}
	}

	return out
}

// compose merges a pending change (state A to B) with a later one (B to C) into A to C.
func compose(first, second *Change) {
	states := flagStates{}
	states.apply(&first.Diff)
	states.apply(&second.Diff)

	first.Diff = states.diff()
	first.Removed = second.Removed
	first.Generation, first.Snapshot = second.Generation, second.Snapshot
	first.Config = newerConfig(first.Config, second.Config)
}

// newerConfig is the configuration of a composed change: the later one, with the newer of the two stamps when both name
// the same configuration. A stamp is the date of the newest boundary that has passed, so a change that was computed
// for an earlier time must not take back the stamp of a later one.
func newerConfig(first, second *ConfigIdentity) *ConfigIdentity {
	if first == nil || second == nil || first.ETag != second.ETag || !stampAfter(first.Stamp, second.Stamp) {
		return second
	}

	kept := *second
	kept.Stamp = first.Stamp

	return &kept
}

// stampAfter reports whether the date of the stamp a is after the one of b. A stamp is a count of nanoseconds in base
// 36 or, for a date outside what 64 bits of nanoseconds hold, "~" seconds "." nanoseconds ([stampOf]). No stamp (or
// one that is no stamp) is before every date.
func stampAfter(a, b string) bool {
	dateA, okA := stampTime(a)
	dateB, okB := stampTime(b)

	if okA != okB {
		return okA // a stamp is after no stamp
	}

	return dateA.After(dateB)
}

// stampTime is the date of a stamp, false for no stamp (or one that is no stamp).
func stampTime(stamp string) (time.Time, bool) {
	text, extreme := strings.CutPrefix(stamp, "~")
	secText, nanoText, _ := strings.Cut(text, ".")

	if !extreme {
		secText, nanoText = "0", text // a count of nanoseconds
	}

	seconds, errSec := strconv.ParseInt(secText, stampBase, 64)
	nanos, errNano := strconv.ParseInt(nanoText, stampBase, 64)

	if errSec != nil || errNano != nil {
		return time.Time{}, false
	}

	return time.Unix(seconds, nanos).UTC(), true
}
