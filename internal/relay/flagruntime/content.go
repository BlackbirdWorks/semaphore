package flagruntime

import (
	"hash/fnv"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// The states of an input object. An empty state means [ObjectOK].
const (
	// ObjectOK: Bytes hold the verified content of the object.
	ObjectOK ObjectState = "ok"
	// ObjectStale: the content could not be refreshed; keep the last good content. A stale object that carries
	// Bytes and whose name this runtime never loaded (a restart that restored the document reader's state) is read
	// from them as the last good content, and is reported stale.
	ObjectStale ObjectState = "stale"
	// ObjectMissing: the object is listed but its content is not available; keep the last good content.
	ObjectMissing ObjectState = "missing"
	// ObjectPending: the object was never loaded.
	ObjectPending ObjectState = "pending"
	// ObjectInvalid is only reported in a [Status]: the bytes could not be decoded and the last good content
	// is kept. It is not accepted as input.
	ObjectInvalid ObjectState = "invalid"
)

// Kinds and formats of the objects that the runtime reads.
const (
	// KindFlags is an object of flags, parsed with the engine parser.
	KindFlags = flagspec.KindFlags
	// KindFlagSets is an object of flag-set documents.
	KindFlagSets = flagspec.KindFlagSets
	// KindSegments is an object of segments documents: accepted, validated and used for evaluation (the relay
	// builds the segment catalog of each flag set from it, see segcatalog.go).
	KindSegments = flagspec.KindSegments
)

// ObjectState is the state of an [Object] in a [Content].
type ObjectState string

// Content is one verified snapshot of the content. The document reader builds it; this package never
// reads a document. Objects of another kind than [KindFlags], [KindFlagSets] and [KindSegments] are ignored.
type Content struct {
	// Objects are the objects by document object name.
	Objects map[string]Object
	// CreatedAt is the createdAt of a document that an embedder hands over; the relay leaves it zero: the date of a flag
	// set is the newest modification time of its objects ([Object.Modified]).
	CreatedAt time.Time
	// Generation is the document generation of the content, at least 1.
	Generation uint64
	// Revision is the sequence number of the snapshot the content comes from, zero when it has none. A caller that
	// must know when its snapshot was decided waits for it with [Engine.Await].
	Revision uint64
}

// Object is one object of a [Content].
type Object struct {
	// Modified is the modification time that the store reports for the object (for the flag set document of a flag
	// set, the newest of the objects it is made of); zero when the store does not say. It is the same on every replica
	// that reads the same content, so the date of a flag set derived from it is too.
	Modified time.Time
	// Kind is [KindFlags], [KindFlagSets] or [KindSegments].
	Kind string
	// Place is where the object is read from, as connection/key, for the messages that name a file. Empty when the
	// source does not know: the object name stands in.
	Place string
	// Format is "yaml", "json" or (flags only) "toml".
	Format string
	// Checksum identifies the bytes (the document value). When empty, the checksum is computed from Bytes.
	Checksum string
	// State is the state of the object; empty means [ObjectOK].
	State ObjectState
	// Reason says why the state is not ok; it is shown in the status.
	Reason string
	// Tree is the tree of Bytes that the caller read to validate them: for a YAML flags object the node tree that
	// [flagspec.ParseFlagsTree] gave (the strict read of the checks rewrote time nodes of it, which does not change
	// what the builder decodes), for a JSON flags object the tree of [flagspec.UnmarshalFlagsTree], of which the builder
	// reads the unknown fields only. The builder reads the tree and does not parse the bytes again; it is nil when the
	// caller has none, and the builder parses Bytes. The first build that claims it with [flagspec.FlagsTree.Take] reads
	// it and releases it; another build parses the bytes.
	Tree *flagspec.FlagsTree
	// Decoded holds the flags of Tree that the validation decoded already (see [DecodedFlags]); the build that claims
	// Tree uses them and lets go of them, any other build ignores them. A TOML flags object has no tree: its first
	// build takes them. It is nil when the caller has none.
	Decoded *DecodedFlags
	// Bytes are the verified bytes; only read when the state is ok, or stale for a name never loaded.
	Bytes []byte
	// Origin identifies where the object is read from (a hash of its place), zero when the source does not know. A
	// flags object that appears under a new name and has the origin of one that ran takes the unchanged flags of that
	// one over (see [Builder.Build]); zero means unknown, and nothing is taken over.
	Origin uint64
	// KeyedOnly tells that every flag set that lists the object has API keys. An object without it takes over nothing
	// (segment member sets, lookup caches) from what the running runtime built for keyed flag sets only.
	KeyedOnly bool
	// KeyedToo tells that a flag set with API keys lists the object besides one without: the two share what the running
	// runtime built for it, so the keyed flag set keeps its loaded segments.
	KeyedToo bool
}

func (o *Object) state() ObjectState {
	if o.State == "" {
		return ObjectOK
	}

	return o.State
}

func (o *Object) checksum() string {
	if o.Checksum != "" {
		return o.Checksum
	}

	return flagspec.ChecksumOf(o.Bytes).Value
}

// OriginOf is the place an object is read from: a hash of its connection and its key, the value of [Object.Origin]. It
// is never zero.
func OriginOf(connection, key string) uint64 {
	sum := fnv.New64a()

	_, _ = sum.Write([]byte(connection))
	_, _ = sum.Write([]byte{0})
	_, _ = sum.Write([]byte(key))

	return max(sum.Sum64(), 1)
}
