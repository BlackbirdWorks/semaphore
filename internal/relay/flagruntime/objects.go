package flagruntime

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// parseKey identifies one parse: the checksum of the bytes, the cache key (format plus checksum), and whether the
// parse was made for this object just now.
type parseKey struct {
	sum, key string
	fresh    bool
}

// flagObject computes the state of one flags object; it returns prev itself when nothing changed.
func (st *stage) flagObject(ctx context.Context, name string, obj *Object, prev *objState) *objState {
	state := obj.state()
	if state == ObjectStale && adoptsStale(obj, prev != nil && prev.loaded) {
		return st.staleFlagObject(ctx, name, obj, prev)
	}

	if state != ObjectOK {
		return flagKept(name, obj, state, prev)
	}

	sum := obj.checksum()
	if prev != nil && prev.state == ObjectOK && prev.checksum == sum && prev.format == obj.Format {
		return prev
	}

	key := obj.Format + "\x00" + sum
	parsed, fresh := st.parsedFlags(ctx, name, obj, st.donorOf(obj, prev), sum, key)
	next, encoded := flagNext(name, obj, prev, parsed, parseKey{sum: sum, key: key, fresh: fresh})
	st.built.Stats.Encoded += encoded

	if next == prev {
		return prev
	}

	next.refKey = key
	next.status = flagsStatus(next)

	st.swapRef(prev, next)

	return next
}

// adoptsStale tells that a stale object is read: it carries bytes (the last good content of the manifest reader,
// for example restored from its cache directory) and this runtime has no content of the name yet. Without it a
// restart would lose the last-known-good content that the reader kept for it.
func adoptsStale(obj *Object, held bool) bool {
	return !held && len(obj.Bytes) > 0
}

// staleFlagObject reads the bytes of a stale object as its last good content and reports the object as stale.
func (st *stage) staleFlagObject(ctx context.Context, name string, obj *Object, prev *objState) *objState {
	fresh := *obj
	fresh.State, fresh.Reason = ObjectOK, ""

	next := st.flagObject(ctx, name, &fresh, prev)
	if next.state != ObjectOK {
		return next
	}

	held := *next
	held.state, held.reason = ObjectStale, obj.Reason
	held.status = flagsStatus(&held)

	return &held
}

// parsedFlags returns the parse result of an object, from the cache or by parsing it once.
func (st *stage) parsedFlags(
	ctx context.Context,
	name string,
	obj *Object,
	prev *objState,
	sum, key string,
) (*parsedFlags, bool) {
	parsed, cached := st.lookupFlags(key)
	if !cached {
		parsed = parseFlags(ctx, st.b.svc, obj, prev, parseConfig{
			maxSteps:  st.b.opts.MaxSteps,
			inProcess: !st.b.opts.DisableInProcess,
		})
		st.built.flagSet[key] = parsed
		st.built.Stats.FlagsReused += parsed.reused
		st.built.Stats.ChecksReused += parsed.checksReused

		if parsed.treeTaken {
			st.built.Stats.TreesTaken++
		}

		st.emit(name, KindFlags, sum)
	}

	return parsed, !cached
}

// flagNext is the state of an object whose bytes changed. It returns prev when an undecodable object stays so:
// the reason of an invalid state is the decoder error of its own key, so the same key gives the same reason.
func flagNext(name string, obj *Object, prev *objState, parsed *parsedFlags, attempt parseKey) (*objState, int) {
	if parsed.err != nil {
		if prev != nil && prev.state == ObjectInvalid && prev.attempted == attempt.key {
			return prev, 0
		}

		next := keepFrom(name, prev)
		next.state, next.reason, next.attempted = ObjectInvalid, parsed.err.Error(), attempt.key

		return next, 0
	}

	if prev != nil && prev.loaded && prev.checksum == attempt.sum && prev.format == obj.Format {
		// the same content as the one held (back from stale, missing or invalid): the table is still right
		held := *prev
		held.state, held.reason, held.attempted = ObjectOK, "", ""

		return &held, 0
	}

	table := buildTable(parsed, prev, attempt.fresh)

	return &objState{
		name:          name,
		origin:        obj.Origin,
		format:        obj.Format,
		checksum:      attempt.sum,
		state:         ObjectOK,
		loaded:        true,
		flags:         table.flags,
		hashes:        table.hashes,
		enc:           table.enc,
		refs:          table.refs,
		wide:          table.wide,
		rejected:      table.rejected,
		sources:       parsed.sources,
		unknownFields: parsed.unknownFields,
		unknownCount:  parsed.unknownCount,
		content:       tableHash(table.hashes),
	}, table.encoded
}

func (st *stage) swapRef(prev, next *objState) {
	if prev != nil && prev.refKey != next.refKey {
		st.release(prev.refKey, false)
	}

	if prev == nil || prev.refKey != next.refKey {
		st.hold(next.refKey, false)
	}
}

// keepFrom returns a state that holds the last good content of prev.
func keepFrom(name string, prev *objState) *objState {
	next := &objState{name: name}

	if prev != nil && prev.loaded {
		next.flags, next.checksum, next.format = prev.flags, prev.checksum, prev.format
		next.rejected, next.hashes, next.content, next.loaded = prev.rejected, prev.hashes, prev.content, true
		next.enc = prev.enc
		next.refs = prev.refs
		next.wide = prev.wide
		next.sources = prev.sources
		next.unknownFields, next.unknownCount = prev.unknownFields, prev.unknownCount
	}

	return next
}

// flagKept handles an object that is stale, missing or pending: the last good content stays.
func flagKept(name string, obj *Object, state ObjectState, prev *objState) *objState {
	if prev != nil && prev.state == state && prev.reason == obj.Reason {
		return prev
	}

	next := keepFrom(name, prev)
	next.state, next.reason = state, obj.Reason

	if prev != nil {
		next.refKey, next.attempted = prev.refKey, prev.attempted
	}

	if next.format == "" {
		next.format = obj.Format
	}

	next.status = flagsStatus(next)

	return next
}

func flagsStatus(held *objState) *ObjectStatus {
	return &ObjectStatus{
		Name: held.name, Kind: KindFlags, State: held.state, Checksum: held.checksum, Reason: held.reason,
		Rejected: held.rejected, UnknownFields: held.unknownCount, UnknownFieldPaths: held.unknownFields,
		Flags: len(held.flags), EncodedBytes: held.enc.bytes(), Warnings: flagWarnings(held.flags),
	}
}

// flagWarnings lists the warnings of the flags, in the order of the flag keys (only the warnings are sorted, not
// the flags).
func flagWarnings(flags map[string]*flagdef.InternalFlag) []FlagWarning {
	var out []FlagWarning

	for name, flag := range flags {
		for _, reason := range flag.Warnings() {
			out = append(out, FlagWarning{Flag: name, Reason: reason})
		}
	}

	slices.SortFunc(out, func(a, b FlagWarning) int {
		return cmp.Or(strings.Compare(a.Flag, b.Flag), strings.Compare(a.Reason, b.Reason))
	})

	return out
}

// docObject computes the state of one flag-set document object.
func (st *stage) docObject(name string, obj *Object, prev *docState) *docState {
	state := obj.state()
	if state == ObjectStale && adoptsStale(obj, prev != nil && prev.parsed != nil) {
		return st.staleDocObject(name, obj, prev)
	}

	if state != ObjectOK {
		return docKept(name, obj, state, prev)
	}

	sum := obj.checksum()
	if prev != nil && prev.state == ObjectOK && prev.checksum == sum {
		return prev
	}

	next := docNext(name, prev, st.parsedDoc(name, obj, sum), sum)
	if next == prev {
		return prev
	}

	next.refKey = sum
	next.status = docStatus(next)

	st.swapDocRef(prev, next)

	return next
}

// staleDocObject reads the bytes of a stale document as its last good content and reports it as stale.
func (st *stage) staleDocObject(name string, obj *Object, prev *docState) *docState {
	fresh := *obj
	fresh.State, fresh.Reason = ObjectOK, ""

	next := st.docObject(name, &fresh, prev)
	if next.state != ObjectOK {
		return next
	}

	held := *next
	held.state, held.reason = ObjectStale, obj.Reason
	held.status = docStatus(&held)

	return &held
}

// parsedDoc returns the decoded document, from the cache or by decoding it once.
func (st *stage) parsedDoc(name string, obj *Object, sum string) *parsedDoc {
	parsed, cached := st.lookupDoc(sum)
	if !cached {
		parsed = parseDoc(obj)
		st.built.docSet[sum] = parsed

		st.emit(name, KindFlagSets, parsed.publicChecksum)
	}

	return parsed
}

// docNext is the state of a document whose bytes changed.
func docNext(name string, prev *docState, parsed *parsedDoc, sum string) *docState {
	if parsed.err != nil {
		if prev != nil && prev.state == ObjectInvalid && prev.attempted == sum {
			return prev
		}

		next := keepDoc(name, prev)
		next.state, next.reason, next.attempted = ObjectInvalid, parsed.err.Error(), sum

		return next
	}

	if prev != nil && prev.parsed != nil && prev.checksum == sum {
		held := *prev
		held.state, held.reason, held.attempted = ObjectOK, "", ""

		return &held
	}

	return &docState{name: name, parsed: parsed, checksum: sum, state: ObjectOK}
}

func docKept(name string, obj *Object, state ObjectState, prev *docState) *docState {
	if prev != nil && prev.state == state && prev.reason == obj.Reason {
		return prev
	}

	next := keepDoc(name, prev)
	next.state, next.reason = state, obj.Reason

	if prev != nil {
		next.refKey, next.attempted = prev.refKey, prev.attempted
	}

	next.status = docStatus(next)

	return next
}

func (st *stage) swapDocRef(prev, next *docState) {
	if prev != nil && prev.refKey != next.refKey {
		st.release(prev.refKey, true)
	}

	if prev == nil || prev.refKey != next.refKey {
		st.hold(next.refKey, true)
	}
}

func keepDoc(name string, prev *docState) *docState {
	next := &docState{name: name}

	if prev != nil && prev.parsed != nil {
		held := *prev
		next = &held
	}

	return next
}

func docStatus(held *docState) *ObjectStatus {
	var (
		flagSets       int
		unknownCount   int
		unknownFields  []string
		publicChecksum string
	)

	if held.parsed != nil {
		unknownCount, unknownFields = held.parsed.unknownCount, held.parsed.unknownFields
		publicChecksum = held.parsed.publicChecksum

		if held.parsed.doc != nil {
			flagSets = len(held.parsed.doc.FlagSets)
		}
	}

	return &ObjectStatus{
		Name: held.name, Kind: KindFlagSets, State: held.state, Checksum: publicChecksum, RawChecksum: held.checksum,
		Reason: held.reason, UnknownFields: unknownCount, UnknownFieldPaths: unknownFields, Flags: flagSets,
	}
}

// donorOf returns the object to take flags over from: prev, the running object of the same name, or else the running
// object that was read from the place of obj under another name, or nil. A source that
// names its objects by their content gives a changed file a new name: the flags of that file that did not change are
// taken over from the object it replaces, which is only read to take flags over and is not the previous state of
// the new name.
func (st *stage) donorOf(obj *Object, prev *objState) *objState {
	if prev != nil {
		return prev
	}

	if obj.Origin == 0 {
		return nil
	}

	if st.byOrigin == nil {
		st.byOrigin = make(map[uint64]*objState)

		for _, old := range st.prev.objects {
			if old.origin != 0 && old.loaded {
				st.byOrigin[old.origin] = old
			}
		}
	}

	return st.byOrigin[obj.Origin]
}
