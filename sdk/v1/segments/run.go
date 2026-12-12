package segments

import (
	"errors"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// source gives the members of a call one at a time, and [io.EOF] at the end.
type source = segmentadmin.Source

// member states of the map that a diff builds.
const (
	stateStale uint8 = iota // in the store, not in the list: to remove
	stateKept               // in the store and in the list
	stateNew                // in the list, not in the store: to add
)

// run is the state of one call that writes.
type run struct {
	// keeper renews the lock while the call holds it: nil for a dry run.
	keeper   *segmentadmin.Keeper
	held     *Diff // the diff that [Diff.Apply] applies: refused with [ErrStale] when the plan under the lock differs
	seg      *segment
	rep      *Report
	members  map[string]uint8
	planned  map[string]struct{} // the ids of a dry run that were looked up
	writer   *Writer
	call     callConfig
	token    string
	pending  string // the pending id that the signal of this call clears
	chunk    []string
	stale    int64
	locked   bool
	lostLock bool // a write found the lock taken by another writer: the record is not this call's to fill
	unproven bool // a renewal failed with no answer about the lock: the call cannot prove that it still holds it
	unsure   bool // a call failed after it was sent: what it confirmed is not all it did
	force    bool // the call is an explicit announcement: the version key is written for a lookup segment too
	record   bool // the call records a change that was made elsewhere: it ends its own mark only
	// keyDone: the change that the call records wrote the version key itself, so the call does not write it again
	keyDone bool
	sent    bool
	diffed  bool
	// replaced: the mark of a pending mark replaced a mark that another call had left: this call announces too
	replaced bool
	// inherited: the pending mark was set by an earlier call that did not finish telling the relays; this call sends it
	inherited bool
	// adopted: a record found the mark of another writer in place of its own and ended it
	adopted bool
}

// count is a number of members that may be unknown.
type count struct {
	n  int64
	ok bool
}

// lease is what every mutating call of the port carries: the segment, the token of the call and the life of its lock.
func (r *run) lease() *store.Lease {
	return &store.Lease{Ref: &r.seg.ref, Token: r.token, TTL: r.writer.cfg.lockTTL}
}

// refused records a refusal of a guarded call and tells whether it was one: a lock that is not the token's is a known
// loss, after which the call writes nothing more (the pending mark that it set stays for the next writer or a bump).
func (r *run) refused(err error) bool {
	if errors.Is(err, store.ErrLockNotHeld) {
		r.lostLock = true

		return true
	}

	return false
}

func (w *Writer) begin(name string, calls []CallOption) (*run, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	r := &run{writer: w, seg: seg, rep: &Report{}, members: map[string]uint8{}, planned: map[string]struct{}{}}

	for _, opt := range calls {
		if opt != nil {
			opt(&r.call)
		}
	}

	r.rep.DryRun = r.call.dryRun

	r.token, err = newToken(tokenBytes)
	if err != nil {
		return nil, err
	}

	return r, nil
}
