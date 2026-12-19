package flagdata_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	treeJSONFile = "flags/a.json"
	treeTOMLFile = "flags/a.toml"
	// treeMergeFile is a YAML flag file that passes the checks and is not a plain mapping: the builder reads it as a
	// whole, from the same tree.
	treeMergeFile = "base: &b\n  variations: {a: 1}\n  defaultRule: {variation: a}\nf:\n  <<: *b\n"
	treeJSONBody  = `{"f": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}}}`
	treeTOMLBody  = "[f]\n[f.variations]\na = 1\n[f.defaultRule]\nvariation = \"a\"\n"
	treeYAMLBody  = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
)

// treesOf counts the flags objects of a content that come with a tree.
func treesOf(content *flagruntime.Content) int {
	count := 0

	for name := range content.Objects {
		obj := content.Objects[name]
		if obj.Kind == flagruntime.KindFlags && obj.Tree != nil {
			count++
		}
	}

	return count
}

// decodedOf counts the flags objects of a content that come with the flags that the validation decoded.
func decodedOf(content *flagruntime.Content) int {
	count := 0

	for name := range content.Objects {
		obj := content.Objects[name]
		if obj.Kind == flagruntime.KindFlags && obj.Decoded != nil {
			count++
		}
	}

	return count
}

// The consumer hands the builder the tree it read to validate a YAML or JSON flag file; a TOML file is read once, by
// the builder, and has none.
func TestConsumer_Submit_Trees(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files     map[string]string
		name      string
		held      int
		wantTrees int
		// wantDecoded is the number of objects that come with the decode of their flags: a file that is a plain mapping
		wantDecoded int
	}{
		{name: "a YAML file", files: map[string]string{fileA: treeYAMLBody}, wantTrees: 1, wantDecoded: 1},
		{name: "a YAML file that is not a plain mapping", files: map[string]string{fileA: treeMergeFile}, wantTrees: 1},
		{
			name: "a JSON file", files: map[string]string{treeJSONFile: treeJSONBody}, wantTrees: 1, wantDecoded: 1,
		},
		{
			name:        "a TOML file has no tree, its decode goes to the builder",
			files:       map[string]string{treeTOMLFile: treeTOMLBody},
			wantDecoded: 1,
		},
		{name: "a YAML file that is JSON text", files: map[string]string{fileA: treeJSONBody}, wantTrees: 1},
		{
			name:      "one of each format, the TOML file has a decode and no tree",
			files:     map[string]string{fileA: treeYAMLBody, treeJSONFile: treeJSONBody, treeTOMLFile: treeTOMLBody},
			wantTrees: 2, wantDecoded: 3,
		},
		{
			name:      "two YAML files that hold the same bytes share the one tree",
			files:     map[string]string{fileA: treeYAMLBody, fileB: treeYAMLBody},
			wantTrees: 1, wantDecoded: 1,
		},
		{
			name:      "two YAML files of other bytes",
			files:     map[string]string{fileA: flagFile(1), fileB: flagFile(2)},
			wantTrees: 2, wantDecoded: 2,
		},
		{name: "a bound that the file does not fit", files: map[string]string{fileA: treeYAMLBody}, held: 8},
		{name: "a negative bound holds no tree", files: map[string]string{fileA: treeYAMLBody}, held: -1},
		{name: "a bound that one file fits", files: map[string]string{fileA: flagFile(1), fileB: flagFile(2)},
			held: len(flagFile(1)), wantTrees: 1, wantDecoded: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			cons := flagdata.New(&flagdata.Config{Applier: rec, Now: newFakeClock().Now, HeldTreeBytes: tt.held})
			rig := &rig{cons: cons, rec: rec}

			rig.feed(setEvent(setOne, treeSetOf(tt.files), tt.files), pass(setOne))

			contents := rec.all()
			require.Len(t, contents, 1)
			assert.Equal(t, tt.wantTrees, treesOf(contents[0]))
			assert.Equal(t, tt.wantDecoded, decodedOf(contents[0]))
		})
	}
}

// treeSetOf is a flag set file that names the keys of files.
func treeSetOf(files map[string]string) string {
	var text strings.Builder

	_, _ = text.WriteString("apiKeys: [key-a]\nflags:\n")

	for key := range files {
		_, _ = text.WriteString("  - {key: " + key + "}\n")
	}

	return text.String()
}

// A tree waits for one pass: a flag file that is read again later (the same bytes, a flag set file that is new) comes
// with no tree, as the tree went with the content of the pass that read it.
func TestConsumer_Submit_TreesAreHeldForOnePass(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	files := map[string]string{fileA: treeYAMLBody}

	rig.feed(setEvent(setOne, setNoName, files), pass(setOne))
	rig.feed(setEvent(setTwo, "apiKeys: [key-b]\nflags:\n  - {key: flags/a.yaml}\n", files), pass(setOne, setTwo))

	contents := rig.rec.all()
	require.Len(t, contents, 2)
	assert.Equal(t, 1, treesOf(contents[0]), "the first pass read the file")
	assert.Zero(t, treesOf(contents[1]), "the second pass reads no file: its check is held")
}

// A file that the checks refuse is no content, so its tree goes to nobody.
func TestConsumer_Submit_RefusedFileHasNoTree(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: "f: [\n"}), pass(setOne))

	contents := rig.rec.all()
	require.Len(t, contents, 1)
	assert.Zero(t, treesOf(contents[0]))
	assert.NotEmpty(t, rig.cons.Status().Invalid)
}

// buildOf builds a content with a new builder and gives what it built.
func buildOf(t *testing.T, content *flagruntime.Content) *flagruntime.Built {
	t.Helper()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	built, err := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}).Build(t.Context(), content)
	require.NoError(t, err)

	return built
}

// A version of a flag set file that a newer one replaces in the same pass is not built, so its tree goes at once and
// returns its share of the bound: the builder takes the tree of the newest version, and a file of another flag set that
// fits only because the old tree was dropped gets its tree too.
func TestConsumer_Submit_SupersededTreeIsDropped(t *testing.T) {
	t.Parallel()

	size := len(flagFile(1))
	rec := &recorder{}
	// room for two trees: the old version, the new one (the third file needs the room of the old one)
	cons := flagdata.New(&flagdata.Config{Applier: rec, Now: newFakeClock().Now, HeldTreeBytes: 2 * size})
	rig := &rig{cons: cons, rec: rec}

	rig.feed(
		setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
		setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}),
		setEvent(setTwo, "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n", map[string]string{fileB: flagFile(3)}),
		pass(setOne, setTwo),
	)

	contents := rec.all()
	require.Len(t, contents, 1)
	assert.Equal(t, 2, treesOf(contents[0]), "the new version and the file of the other flag set")

	built := buildOf(t, contents[0])
	assert.Equal(t, 2, built.Stats.TreesTaken)

	one := built.Runtime.FlagSets["one"]
	require.NotNil(t, one)

	want := buildOf(t, &flagruntime.Content{Objects: withoutTrees(contents[0].Objects), Generation: 1})
	assert.Equal(t, want.Runtime.FlagSets["one"].Flags, one.Flags, "the flags are the ones of the newest bytes")
	assert.Zero(t, want.Stats.TreesTaken)
}

// withoutTrees is the objects of a content as the builder would get them from a consumer that holds no tree.
func withoutTrees(objects map[string]flagruntime.Object) map[string]flagruntime.Object {
	out := make(map[string]flagruntime.Object, len(objects))

	for name := range objects {
		obj := objects[name]
		obj.Tree = nil
		out[name] = obj
	}

	return out
}

// The default bound is 4 MiB of text: a YAML file of that size comes with a tree, one byte more does not.
func TestConsumer_Submit_DefaultBound(t *testing.T) {
	t.Parallel()

	const bound = 4 << 20

	tests := []struct {
		name      string
		size      int
		wantTrees int
	}{
		{name: "at the bound", size: bound, wantTrees: 1},
		{name: "one byte over", size: bound + 1, wantTrees: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// a comment fills the file up to its size
			body := treeYAMLBody + "# " + strings.Repeat("c", tt.size-len(treeYAMLBody)-3) + "\n"
			require.Len(t, body, tt.size)

			rec := &recorder{}
			cons := flagdata.New(&flagdata.Config{Applier: rec, Now: newFakeClock().Now})
			rig := &rig{cons: cons, rec: rec}

			rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: body}), pass(setOne))

			contents := rec.all()
			require.Len(t, contents, 1)
			assert.Equal(t, tt.wantTrees, treesOf(contents[0]))
			assert.Equal(t, tt.wantTrees, buildOf(t, contents[0]).Stats.TreesTaken)
		})
	}
}
