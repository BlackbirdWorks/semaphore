package segments

import (
	"errors"
	"sync"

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

// run is the state of one call that writes. The mutable flags are in four groups; each group says which fields
// change together, who sets them and which combinations can happen. A flag is read through its group:
// r.hold (the lock), r.out (what was sent), r.pend (the pending mark) and r.kind (the kind of call).
type run struct {
	seg      *segment
	writer   *Writer
	rep      *Report             // the report of the call, filled as it goes
	planned  map[string]struct{} // the ids of a dry run that were looked up
	held     *Diff               // the diff that [Diff.Apply] applies: refused with [ErrStale] when the plan differs
	members  map[string]uint8
	call     callConfig
	hold     lockState
	token    string
	pend     markState
	chunk    []string
	mu       sync.Mutex // guards the fields that the workers of a streamed call change: rep, planned, out, hold, pend
	cbMu     sync.Mutex // serialises the callbacks of a streamed call
	streamed bool       // the call is a [Writer.SetStream]: a dry run takes the lock too, for its staging set
	stale    int64
	kind     modeState
	out      sendState
}

// lockState is what the call knows about its lock. Set by start (locked, keeper), by the keeper and the writes
// (lostLock) and by the renewals (unproven). Invariants: a dry run takes no lock (keeper is nil); lostLock is a
// known loss (a write was refused because another writer holds the lock) and unproven is an unknown one (a
// renewal got no answer): both only ever turn true, and a call with either true never writes a record.
type lockState struct {
	// keeper renews the lock while the call holds it: nil for a dry run.
	keeper   *segmentadmin.Keeper
	locked   bool
	lostLock bool // a write found the lock taken by another writer: the record is not this call's to fill
	unproven bool // a renewal failed with no answer about the lock: the call cannot prove that it still holds it
}

// sendState is what the call sent to the store. Set by the write steps (sent, unsure) and by compare (diffed).
// Invariants: unsure implies sent; diffed is true once the plan counted the stale ids, which is when the member count
// can be derived from the report.
type sendState struct {
	sent   bool // a batch or a swap went out: a lost reply may hide a change that was applied
	unsure bool // a call failed after it was sent: what it confirmed is not all it did
	diffed bool // the plan of the call counted the stale ids (stale is valid)
}

// markState is the pending mark of the call. Set by markPending, inheritMark, seePending and settleRecord, and by the
// pending mark that a caller of the bridge hands in. Invariants: pending is the id that the signal of this call clears
// (empty for none); inherited means the mark came from an earlier call that did not finish, so this call sends the
// signal even when it changes nothing; replaced means the caller's own mark replaced another one, so the signal of the
// change covers both; adopted is set only by a record, never by a plain write.
type markState struct {
	pending   string // the pending id that the signal of this call clears
	inherited bool   // the pending mark was set by an earlier call that did not finish telling the relays: send it
	replaced  bool   // the mark of a pending mark replaced a mark that another call had left: this call announces too
	adopted   bool   // a record found the mark of another writer in place of its own and ended it
}

// modeState is what kind of call this is. Set once, by the entry point, before the call starts. Invariants: force
// (Bump) and record (a record of the bridge) are never both true; keyDone is meaningful only with record, and
// settleRecord turns record and keyDone off when it adopts the mark of another writer.
type modeState struct {
	force   bool // the call is an explicit announcement: the version key is written for a lookup segment too
	record  bool // the call records a change that was made elsewhere: it ends its own mark only
	keyDone bool // the change that the call records wrote the version key itself, so the call does not write it again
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
		r.hold.lostLock = true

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
