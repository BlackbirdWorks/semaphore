package flagdata

import (
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// Restored is the state a restart brings back from the cache directory: the generation the last run served and the
// objects it held.
type Restored struct {
	// ETag is the ETag of the restored generation.
	ETag string
	// Document is the restored document, encoded.
	Document []byte
	// Objects are the bytes of the restored objects.
	Objects [][]byte
}

// Seed tells the consumer what a restored state holds, before the first event: the generation and content checksum, so
// that unchanged content keeps the generation and changed content goes above it, and the last good version of each flag
// set file. The content is handed to the pipeline at once, so a start while the store is down serves the last
// generation. It does not restore who owns a flag set name, API key or public flag key: no rule of correctness or
// security depends on what is stored on disk, so the first pass decides the claims as a start without a cache does.
// Seed must be called before Run, and once.
func (c *Consumer) Seed(restored *Restored) {
	doc, _, err := flagspec.Unmarshal(restored.Document)
	if err != nil || doc.Channel != Channel || c.gen > 0 {
		return
	}

	c.gen = doc.Generation

	if doc.CreatedAt != nil {
		c.created = *doc.CreatedAt
	}

	c.sum = strings.Trim(restored.ETag, `"`)

	byChecksum := make(map[string][]byte, len(restored.Objects))
	for _, body := range restored.Objects {
		byChecksum[flagspec.ChecksumOf(body).Value] = body
	}

	c.lastGood = restoredVariants(doc, byChecksum)

	objects, publicSum, ok := restoreObjects(doc, byChecksum, c.lastGood)
	if !ok {
		// a restored state that lacks an object is not served: the first pass brings the content
		c.gen, c.sum, c.lastGood = 0, "", map[string]*variant{}

		return
	}

	c.revision++

	// the flag sets of a connection that the cache directory brought back are served: a source of it that cannot be read
	// does not keep the relay out of rotation (the flag sets show as unconfirmed)
	c.cached = map[string]struct{}{}

	for i := range doc.Objects {
		if doc.Objects[i].Kind == flagspec.KindFlagSets && doc.Objects[i].Connection != VirtualConnection {
			c.cached[doc.Objects[i].Connection] = struct{}{}
		}
	}

	sorted := slices.Clone(doc.Objects)
	slices.SortFunc(sorted, func(a, b flagspec.Object) int { return strings.Compare(a.Name, b.Name) })
	c.dates = datesOf(sorted)

	if c.applier != nil {
		c.applier.Submit(&flagruntime.Content{
			Objects: objects, Generation: c.gen, Revision: c.revision,
		})
	}

	// a restored state is served at once, and is no first pull: what is on disk may be partial, so the relay is ready
	// only when the sources have reported once, or when the start bound passes, as without a cache directory
	c.restored = make(map[string]struct{}, len(c.lastGood))
	for id := range c.lastGood {
		c.restored[id] = struct{}{}
	}

	c.mu.Lock()
	c.stats.Generation, c.stats.ContentChecksum = c.gen, publicSum
	c.stats.Unconfirmed = len(c.restored)
	c.mu.Unlock()
}

// publicRestoredObject returns obj with its checksum and size replaced by the keyless digest when obj is a flagSets
// document.
func publicRestoredObject(obj *flagspec.Object, body []byte, vari *variant) (flagspec.Object, bool) {
	if obj.Kind != flagspec.KindFlagSets {
		return *obj, true
	}

	if vari != nil && len(vari.objs) > 0 {
		last := &vari.objs[len(vari.objs)-1]
		if last.obj.Name == obj.Name && last.publicChecksum.Value != "" {
			return last.publicObject(), true
		}
	}

	doc, _, err := flagspec.UnmarshalFlagSet(body)
	if err != nil {
		return flagspec.Object{}, false
	}

	publicSum, publicSize, err := flagruntime.PublicFlagSetDigest(doc)
	if err != nil {
		return flagspec.Object{}, false
	}

	out := *obj
	out.Checksum = publicSum
	out.Size = publicSize

	return out, true
}

// restoredVariants rebuilds the last good version of each flag set file from a restored document, by the name of the
// object of its flag set document: a flag set file that is not usable in the first pass after a restart keeps what it
// served before it.
func restoredVariants(doc *flagspec.Document, byChecksum map[string][]byte) map[string]*variant {
	byName := map[string]*builtObj{}

	for i := range doc.Objects {
		obj := doc.Objects[i]

		body, ok := byChecksum[obj.Checksum.Value]
		if ok && obj.Kind != flagspec.KindFlagSets {
			byName[obj.Name] = restoredObject(&obj, body)
		}
	}

	out := map[string]*variant{}

	for i := range doc.Objects {
		obj := &doc.Objects[i]
		if obj.Kind != flagspec.KindFlagSets {
			continue
		}

		vari := restoredVariant(obj, byChecksum[obj.Checksum.Value], byName)
		if vari != nil {
			out[obj.Name] = vari
		}
	}

	return out
}

// restoredObject is a flag or segments object of a restored document with its bytes.
func restoredObject(obj *flagspec.Object, body []byte) *builtObj {
	built := &builtObj{obj: *obj, body: body}

	if obj.Kind == flagspec.KindFlags {
		flags, _, err := flagspec.UnmarshalFlags(body, obj.Format)
		if err == nil {
			built.flags = len(flags)
			built.flagKeys = slices.Sorted(maps.Keys(flags))
		}
	}

	return built
}

// restoredVariant is the version a restored flag set document stands for; nil when the document or an object it names
// is not there.
func restoredVariant(obj *flagspec.Object, body []byte, byName map[string]*builtObj) *variant {
	doc, _, err := flagspec.UnmarshalFlagSet(body)
	if err != nil || len(doc.FlagSets) != 1 || body == nil {
		return nil
	}

	publicSum, publicSize, err := flagruntime.PublicFlagSetDigest(doc)
	if err != nil {
		return nil
	}

	set := &doc.FlagSets[0]
	vari := &variant{doc: doc, name: set.Name, keys: slices.Clone(set.APIKeys)}

	for _, name := range slices.Concat(set.Sources, set.SegmentSources) {
		built, ok := byName[name]
		if !ok {
			return nil
		}

		held := *built
		held.underKeys = len(set.APIKeys) > 0
		vari.objs = append(vari.objs, held)
	}

	if len(vari.keys) == 0 {
		for j := range vari.objs {
			vari.flagKeys = append(vari.flagKeys, vari.objs[j].flagKeys...)
		}
	}

	vari.objs = append(vari.objs, builtObj{
		obj: *obj, publicChecksum: publicSum, publicSize: publicSize, body: body,
	})

	return vari
}

// restoredGood is the last good content of each file of a restored version: the cache records the place of every flag
// and segments object, so a file that fails after a restart serves what it served before it, until it loads or leaves
// the flag set file. A cache written by an older release holds the same records, so it is read the same way.
func restoredGood(vari *variant) map[string]heldFile {
	if vari == nil {
		return nil
	}

	good := map[string]heldFile{}

	for i := range vari.objs {
		obj := &vari.objs[i].obj

		kind := flagsource.FileKind(obj.Kind)
		if kind != flagsource.FileFlags && kind != flagsource.FileSegments {
			continue
		}

		ref := flagsource.Ref{Connection: obj.Connection, Key: obj.Key}
		good[goodKey(kind, ref)] = heldFile{
			file:      flagsource.File{Ref: ref, Kind: kind, Bytes: vari.objs[i].body, Modified: modifiedOf(obj)},
			underKeys: vari.objs[i].underKeys,
		}
	}

	return good
}

func restoreObjects(
	doc *flagspec.Document, byChecksum map[string][]byte, lastGood map[string]*variant,
) (map[string]flagruntime.Object, string, bool) {
	objects := make(map[string]flagruntime.Object, len(doc.Objects))
	publicObjects := make([]flagspec.Object, len(doc.Objects))
	public := publicNamesOf(slices.Collect(maps.Values(lastGood)))

	for i := range doc.Objects {
		obj := &doc.Objects[i]

		body, ok := byChecksum[obj.Checksum.Value]
		if !ok {
			return nil, "", false
		}

		pubObj, pubOK := publicRestoredObject(obj, body, lastGood[obj.Name])
		if !pubOK {
			return nil, "", false
		}

		publicObjects[i] = pubObj
		objects[obj.Name] = flagruntime.Object{
			Place: obj.Connection + "/" + obj.Key,
			Kind:  obj.Kind, Format: obj.Format, Checksum: obj.Checksum.Value, Bytes: body,
			Origin: flagruntime.OriginOf(obj.Connection, obj.Key), Modified: modifiedOf(obj),
		}

		if _, listed := public[obj.Name]; !listed {
			held := objects[obj.Name]
			held.KeyedOnly = true
			objects[obj.Name] = held
		}
	}

	publicSum, err := manifestChecksum(publicObjects)
	if err != nil {
		return nil, "", false
	}

	return objects, publicSum, true
}
