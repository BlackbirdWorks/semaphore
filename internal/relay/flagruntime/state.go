package flagruntime

import (
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// objState is the state of one flags object. It is immutable once built; a changed object gets a new one.
type objState struct {
	flags         map[string]*flagdef.InternalFlag
	status        *ObjectStatus
	name          string
	format        string
	checksum      string // checksum of the content held in flags
	attempted     string // cache key (format and checksum) of the last bytes that could not be decoded
	reason        string
	refKey        string // key of the parse cache entry this object holds
	state         ObjectState
	hashes        map[string]uint64     // content hash of every flag of flags
	enc           encodings             // the encoded variation values of the flags of flags
	refs          map[string][]string   // the segments that the flags use, for the flags that use some
	wide          map[string]string     // wide-number refusal reasons, for the flags that hold one
	sources       map[string]flagSource // what a later parse needs to take a flag over, see parseTree
	rejected      []FlagRejection
	unknownFields []string
	content       uint64 // order independent hash of the effective flags
	unknownCount  int
	loaded        bool
	origin        uint64 // where the object was read from, see Object.Origin
}

// docState is the state of one flag-set document object.
type docState struct {
	parsed    *parsedDoc
	status    *ObjectStatus
	probs     map[int][]EntryProblem // problems per entry index, valid for sig
	name      string
	checksum  string
	attempted string
	reason    string
	refKey    string
	state     ObjectState
	sig       uint64
	validated bool
}

// setSpec is the definition of a flag set in force.
type setSpec struct {
	// doc is the name of the flag set document that defines the entry: its modification time dates the flag set.
	doc     string
	name    string
	sources []string
	// segSources are the names of the segments objects whose segments the rules of the flag set can use.
	segSources []string
	declKeys   []string // keys as declared
	keys       []string // keys the flag set holds (declared minus the ones another flag set holds)
	declHash   uint64
}

// setState is a built flag set with what it was built from.
type setState struct {
	spec   *setSpec
	fs     *FlagSet
	status *FlagSetStatus
	inputs []*objState
	// segInputs are the segments objects that the set was built from, by pointer, in the order of segSources.
	segInputs []*segState
	notes     []Problem
	// frozen: the entry is invalid, the set keeps the flags it had. placeholder: the entry is invalid and the
	// set never had flags; it only routes its keys.
	frozen      bool
	placeholder bool
}

// state is the committed state of the builder after a build.
type state struct {
	objStatus map[string]*ObjectStatus
	docs      map[string]*docState
	segs      map[string]*segState
	sets      map[string]*setState
	flagSets  map[string]*FlagSet
	byKey     map[string]*FlagSet
	rev       map[string][]string
	objects   map[string]*objState
	setStatus map[string]*FlagSetStatus
	public    *publicView
	// stamps are the modification times of the content that was built, by object name.
	stamps    map[string]time.Time
	entries   []EntryProblem
	withdrawn []WithdrawnSet
	snapSets  []string
	namesVer  uint64
	init      bool
}

func emptyState() *state {
	return &state{
		objects:   map[string]*objState{},
		docs:      map[string]*docState{},
		segs:      map[string]*segState{},
		sets:      map[string]*setState{},
		flagSets:  map[string]*FlagSet{},
		byKey:     map[string]*FlagSet{},
		rev:       map[string][]string{},
		objStatus: map[string]*ObjectStatus{},
		setStatus: map[string]*FlagSetStatus{},
	}
}

func entryProblemOf(object string, fe *flagspec.FieldError) EntryProblem {
	return EntryProblem{Object: object, Name: fe.Name, Reason: fe.Reason, Code: fe.Code, Index: fe.Index}
}
