package flagruntime

import (
	"cmp"
	"maps"
	"strings"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// A segments object is accepted, checked and used for evaluation: the relay decodes it strictly, validates it with the
// rules of the flagspec format, keeps its last good content when a later version is invalid, and reports it in the
// status. Its name resolves for the segmentSources of the flag sets, so a flag set that lists a good segments object
// is served, and the definitions of the object are handed to the engine as the segment catalog of that flag set
// (segcatalog.go); a flag set that lists one that was never good is an invalid entry and keeps the flags it had.

// segState is the state of one segments object.
type segState struct {
	status        *ObjectStatus
	doc           *flagspec.SegmentsDocument    // the last good document, parsed once for its checksum and shared
	sets          map[string]*segment.MemberSet // the members of its static segments, built once and shared
	hashes        map[string]uint64             // the content hash of each definition (members included), built once
	rejected      map[string]struct{}           // the dynamic definitions that the connections cannot serve
	binds         *segmentruntime.Cache         // the bindings of the object, built once and shared by flag sets
	name          string
	place         string   // see [Object.Place]
	repeated      []string // the names that the object defines again: the first definition of each is loaded
	checksum      string
	attempted     string
	reason        string
	state         ObjectState
	unknownFields []string
	segments      int
	unknownCount  int
	origin        uint64 // where the object was read from, see Object.Origin
	loaded        bool
	keyedOnly     bool // see [Object.KeyedOnly]
}

// SegmentRejection is a segments object that the build met with a problem. It is reported once, for the build that
// met the content, not for each build that finds the same content again.
type SegmentRejection struct {
	// Object is the name of the segments object.
	Object string
	// Checksum is the checksum of the content.
	Checksum string
	// Reason says what is wrong, with the path of each field: it quotes no value of the document.
	Reason string
	// Definitions is the number of dynamic definitions that the connections of the bootstrap file cannot serve and
	// that were rejected alone: the object and its other definitions are applied. Zero means that the whole object was
	// rejected and keeps its last good content.
	Definitions int
}

// parsedSegments is an accepted segments document: it holds the first definition of each name.
type parsedSegments struct {
	*flagspec.SegmentsDocument

	// repeated are the names that the object defines again.
	repeated []string
}

// segObject computes the state of one segments object; it returns prev itself when nothing changed. An object that a
// flag set without API keys lists takes over nothing from a state built for keyed flag sets only: not the state, the
// member sets or the lookup caches. A keyed flag set that still lists the object keeps them.
func (st *stage) segObject(name string, obj *Object, prev, donor *segState) *segState {
	if !obj.KeyedOnly && !obj.KeyedToo {
		prev, donor = prev.shared(), donor.shared()
	}

	next := st.segBuild(name, obj, prev, donor)
	if next.keyedOnly != obj.KeyedOnly {
		marked := *next
		marked.keyedOnly = obj.KeyedOnly
		next = &marked
	}

	return next
}

// shared is the state when a flag set without API keys may take it over, nil when it was built for keyed ones only.
func (s *segState) shared() *segState {
	if s == nil || s.keyedOnly {
		return nil
	}

	return s
}

// segBuild is [stage.segObject] on the states that the object may take over.
func (st *stage) segBuild(name string, obj *Object, prev, donor *segState) *segState {
	state := obj.state()
	if state == ObjectStale && adoptsStale(obj, prev != nil && prev.loaded) {
		fresh := *obj
		fresh.State, fresh.Reason = ObjectOK, ""

		next := st.segObject(name, &fresh, prev, donor)
		if next.state != ObjectOK {
			return next
		}

		held := *next
		held.state, held.reason = ObjectStale, obj.Reason
		held.status = segStatus(&held)

		return &held
	}

	if state != ObjectOK {
		return segKept(name, obj, state, prev)
	}

	sum := obj.checksum()
	if prev != nil && prev.state == ObjectOK && prev.checksum == sum {
		return prev
	}

	doc, info, reason := parseSegments(obj.Bytes)

	st.emit(name, KindSegments, sum)

	if reason != "" {
		if prev != nil && prev.state == ObjectInvalid && prev.attempted == sum {
			return prev
		}

		next := keepSeg(name, prev)
		next.state, next.reason, next.attempted = ObjectInvalid, reason, sum
		next.status = segStatus(next)

		st.built.SegmentRejections = append(st.built.SegmentRejections,
			SegmentRejection{Object: name, Checksum: sum, Reason: next.reason})

		return next
	}

	check := st.noteDynamic(name, sum, doc.SegmentsDocument)

	next := &segState{
		name: name, checksum: sum, state: ObjectOK, loaded: true, segments: len(doc.Segments),
		unknownFields: CapUnknownFieldPaths(info.UnknownFields), unknownCount: len(info.UnknownFields),
		doc: doc.SegmentsDocument, sets: memberSets(doc.SegmentsDocument),
		hashes: definitionHashes(doc.SegmentsDocument), rejected: nameSet(check.Names),
		origin: obj.Origin, place: cmp.Or(obj.Place, name), repeated: doc.repeated,
	}
	// the bindings of the object that this one replaces (a source that names its objects by content gives a changed
	// file a new name): what an unchanged definition built is taken over, so its held set stays
	next.binds = segmentruntime.NewCache(
		st.b.opts.Segments, doc.SegmentsDocument, next.rejected, prevBinds(cmp.Or(prev, donor)))
	next.status = segStatus(next)

	return next
}

// noteDynamic checks the dynamic definitions of an accepted document against the connections and lists the ones that
// are rejected, once for this content.
func (st *stage) noteDynamic(name, sum string, doc *flagspec.SegmentsDocument) segmentruntime.DynamicCheck {
	check := segmentruntime.CheckDynamic(doc, st.b.opts.SegmentStores)
	if len(check.Reasons) > 0 {
		st.built.SegmentRejections = append(st.built.SegmentRejections, SegmentRejection{
			Object: name, Checksum: sum, Reason: "the dynamic definitions that the connections cannot serve are " +
				"rejected, the others are applied: " + strings.Join(check.Reasons, "; "),
			Definitions: len(check.Names),
		})
	}

	return check
}

// parseSegments decodes and validates a segments document and returns the error message as a status reason.
func parseSegments(body []byte) (parsedSegments, flagspec.DecodeInfo, string) {
	doc, info, err := flagspec.UnmarshalSegments(body)
	if err != nil {
		return parsedSegments{}, info, err.Error()
	}

	doc, repeated, err := flagspec.ValidateSegmentsFirstWins(doc)
	if err != nil {
		return parsedSegments{}, info, err.Error()
	}

	return parsedSegments{SegmentsDocument: doc, repeated: repeated}, info, ""
}

func keepSeg(name string, prev *segState) *segState {
	next := &segState{name: name}

	if prev != nil && prev.loaded {
		next.checksum, next.segments, next.loaded = prev.checksum, prev.segments, true
		next.unknownFields, next.unknownCount = prev.unknownFields, prev.unknownCount
		next.doc, next.sets, next.hashes, next.rejected = prev.doc, prev.sets, prev.hashes, prev.rejected
		next.binds, next.place, next.repeated = prev.binds, prev.place, prev.repeated
	}

	return next
}

// segKept handles a segments object that is stale, missing or pending: the last good content stays.
func segKept(name string, obj *Object, state ObjectState, prev *segState) *segState {
	if prev != nil && prev.state == state && prev.reason == obj.Reason {
		return prev
	}

	next := keepSeg(name, prev)
	next.state, next.reason = state, obj.Reason

	if prev != nil {
		next.attempted = prev.attempted
	}

	next.status = segStatus(next)

	return next
}

func segStatus(held *segState) *ObjectStatus {
	return &ObjectStatus{
		Name: held.name, Kind: KindSegments, State: held.state, Checksum: held.checksum, Reason: held.reason,
		UnknownFields: held.unknownCount, UnknownFieldPaths: held.unknownFields, Flags: held.segments,
	}
}

func (st *stage) putSeg(name string, held *segState) {
	if !st.cloneS {
		st.segs = maps.Clone(st.segs)
		st.cloneS = true
	}

	st.segs[name] = held
}

func (st *stage) delSeg(name string) {
	if !st.cloneS {
		st.segs = maps.Clone(st.segs)
		st.cloneS = true
	}

	delete(st.segs, name)
}

// segNamesChanged tells whether the set of names that segmentSources resolve to changed in this build.
func (st *stage) segNamesChanged(changed bool) bool { return changed || st.segGood }

// prevBinds is the bindings of the last good content of the object, which the new content takes over from.
func prevBinds(prev *segState) *segmentruntime.Cache {
	if prev == nil || !prev.loaded {
		return nil
	}

	return prev.binds
}

// segDonorOf returns the running segments object that was read from the place of obj under another name, nil when prev
// is there (the same name is the previous state) or the source does not tell the place.
func (st *stage) segDonorOf(obj *Object, prev *segState) *segState {
	if prev != nil || obj.Origin == 0 {
		return nil
	}

	if st.segByOrigin == nil {
		st.segByOrigin = make(map[uint64]*segState)

		for _, old := range st.prev.segs {
			if old.origin != 0 && old.loaded {
				st.segByOrigin[old.origin] = old
			}
		}
	}

	return st.segByOrigin[obj.Origin]
}
