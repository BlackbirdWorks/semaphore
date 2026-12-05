package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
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

// The consumer hands the builder the tree it read to validate a YAML flag file, and no tree for any other file.
func TestConsumer_Submit_Trees(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		files     map[string]string
		held      int
		wantTrees int
	}{
		{name: "a YAML file", files: map[string]string{fileA: treeYAMLBody}, wantTrees: 1},
		{name: "a YAML file that is not a plain mapping", files: map[string]string{fileA: treeMergeFile}, wantTrees: 1},
		{name: "a JSON file", files: map[string]string{treeJSONFile: treeJSONBody}},
		{name: "a TOML file", files: map[string]string{treeTOMLFile: treeTOMLBody}},
		{name: "a YAML file that is JSON text", files: map[string]string{fileA: treeJSONBody}},
		{
			name:      "one of each format",
			files:     map[string]string{fileA: treeYAMLBody, treeJSONFile: treeJSONBody, treeTOMLFile: treeTOMLBody},
			wantTrees: 1,
		},
		{
			name:      "two YAML files that hold the same bytes share the one tree",
			files:     map[string]string{fileA: treeYAMLBody, fileB: treeYAMLBody},
			wantTrees: 1,
		},
		{
			name:      "two YAML files of other bytes",
			files:     map[string]string{fileA: flagFile(1), fileB: flagFile(2)},
			wantTrees: 2,
		},
		{name: "a bound that the file does not fit", files: map[string]string{fileA: treeYAMLBody}, held: 8},
		{name: "a bound that one file fits", files: map[string]string{fileA: flagFile(1), fileB: flagFile(2)},
			held: len(flagFile(1)), wantTrees: 1},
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
		})
	}
}

// treeSetOf is a flag set file that names the keys of files.
func treeSetOf(files map[string]string) string {
	text := "apiKeys: [key-a]\nflags:\n"

	for key := range files {
		text += "  - {key: " + key + "}\n"
	}

	return text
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
