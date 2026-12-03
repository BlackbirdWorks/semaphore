package flagdata

import (
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// Restored is the state a restart brings back from the cache directory: the generation the last run served and the
// objects it held.
type Restored struct {
	// ETag is the ETag of the restored generation.
	ETag string
	// Manifest is the restored manifest, encoded.
	Manifest []byte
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
	manifest, _, err := controlplane.UnmarshalManifest(restored.Manifest)
	if err != nil || manifest.Channel != Channel || c.gen > 0 {
		return
	}

	c.gen = manifest.Generation

	if manifest.CreatedAt != nil {
		c.created = *manifest.CreatedAt
	}

	c.sum = strings.Trim(restored.ETag, `"`)
	c.lastGood = restoredVariants(manifest, restored.Objects)

	byChecksum := make(map[string][]byte, len(restored.Objects))
	for _, body := range restored.Objects {
		byChecksum[controlplane.ChecksumOf(body).Value] = body
	}

	objects := make(map[string]flagruntime.Object, len(manifest.Objects))

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]

		body, ok := byChecksum[obj.Checksum.Value]
		if !ok {
			// a restored state that lacks an object is not served: the first pass brings the content
			c.gen, c.sum, c.lastGood = 0, "", map[string]*variant{}

			return
		}

		objects[obj.Name] = flagruntime.Object{
			Kind: obj.Kind, Format: obj.Format, Checksum: obj.Checksum.Value, Bytes: body,
			Origin: flagruntime.OriginOf(obj.Connection, obj.Key), Modified: modifiedOf(obj),
		}
	}

	c.revision++

	sorted := slices.Clone(manifest.Objects)
	slices.SortFunc(sorted, func(a, b controlplane.ManifestObject) int { return strings.Compare(a.Name, b.Name) })
	c.dates = datesOf(sorted)

	if c.applier != nil {
		c.applier.Submit(&flagruntime.Content{
			Objects: objects, Generation: c.gen, Revision: c.revision,
		})
	}

	// a restored state is served at once and counts as the first pull: the sources confirm or change it
	c.pulled = true

	c.mu.Lock()
	c.stats.Generation, c.stats.ContentChecksum = c.gen, c.sum
	c.stats.Ready = true
	c.mu.Unlock()
	c.readyOnce.Do(func() { close(c.ready) })
}

// restoredVariants rebuilds the last good version of each flag set file from a restored manifest, by the name of the
// object of its flag set document: a flag set file that is not usable in the first pass after a restart keeps what it
// served before it.
func restoredVariants(manifest *controlplane.Manifest, objects [][]byte) map[string]*variant {
	byChecksum := make(map[string][]byte, len(objects))
	for _, body := range objects {
		byChecksum[controlplane.ChecksumOf(body).Value] = body
	}

	byName := map[string]*builtObj{}

	for i := range manifest.Objects {
		obj := manifest.Objects[i]

		body, ok := byChecksum[obj.Checksum.Value]
		if ok && obj.Kind != controlplane.KindFlagSets {
			byName[obj.Name] = restoredObject(&obj, body)
		}
	}

	out := map[string]*variant{}

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]
		if obj.Kind != controlplane.KindFlagSets {
			continue
		}

		vari := restoredVariant(obj, byChecksum[obj.Checksum.Value], byName)
		if vari != nil {
			out[obj.Name] = vari
		}
	}

	return out
}

// restoredObject is a flag or segments object of a restored manifest with its bytes.
func restoredObject(obj *controlplane.ManifestObject, body []byte) *builtObj {
	built := &builtObj{obj: *obj, body: body}

	if obj.Kind == controlplane.KindFlags {
		flags, _, err := controlplane.UnmarshalFlags(body, obj.Format)
		if err == nil {
			built.flags = len(flags)
			built.flagKeys = slices.Sorted(maps.Keys(flags))
		}
	}

	return built
}

// restoredVariant is the version a restored flag set document stands for; nil when the document or an object it names
// is not there.
func restoredVariant(obj *controlplane.ManifestObject, body []byte, byName map[string]*builtObj) *variant {
	doc, _, err := controlplane.UnmarshalFlagSet(body)
	if err != nil || len(doc.FlagSets) != 1 || body == nil {
		return nil
	}

	set := &doc.FlagSets[0]
	vari := &variant{doc: doc, name: set.Name, keys: slices.Clone(set.APIKeys)}

	for _, name := range slices.Concat(set.Sources, set.SegmentSources) {
		built, ok := byName[name]
		if !ok {
			return nil
		}

		vari.objs = append(vari.objs, *built)
	}

	if len(vari.keys) == 0 {
		for j := range vari.objs {
			vari.flagKeys = append(vari.flagKeys, vari.objs[j].flagKeys...)
		}
	}

	vari.objs = append(vari.objs, builtObj{obj: *obj, body: body})

	return vari
}
