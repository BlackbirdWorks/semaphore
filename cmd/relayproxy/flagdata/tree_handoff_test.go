package flagdata_test

import (
	"maps"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	datedFlag = "d:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n" +
		"    - date: \"2030-01-01T12:00:00Z\"\n      variations: {a: 2}\n" +
		"    - date: 2031-01-01T12:00:00Z\n      variations: {a: 3}\n" +
		"  experimentation:\n    start: \"2030-01-01T12:00:00Z\"\n    end: \"2030-02-01T12:00:00+02:00\"\n"
	anchoredFlags = "base: &b\n  variations: {a: 1}\n  defaultRule: {variation: a}\nf:\n  <<: *b\n  trackEvents: true\n" +
		"g: *b\n"
	jsonFlag  = `{"f": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}}}`
	otherFlag = "o:\n  variations: {v: 5}\n  defaultRule: {variation: v}\n"
)

// buildAll builds the content on a builder of its own and describes the runtime.
func buildAll(t *testing.T, content *flagruntime.Content) (string, flagruntime.Stats) {
	t.Helper()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	built, err := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}).Build(t.Context(), content)
	require.NoError(t, err)

	var out strings.Builder

	describe(t, &out, built.Runtime)

	return out.String(), built.Stats
}

// A flag file that changed is parsed once: the tree that the validation read goes to the builder with the object. What
// the builder makes of it is what it makes of the bytes alone (the strict read of the validation rewrites the dates of
// the tree, and gives it back as the text gave it), the same tree can be built again, and a tree that does not fit the
// budget is not held.
func TestConsumer_HandsOverTheTree(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files          map[string]string
		name           string
		wantTaken      int
		heldTreeBytes  int
		wantSubmits    int
		wantFlagsBuilt int
	}{
		{
			name: "a plain YAML file", files: map[string]string{fileA: flagFile(1)},
			wantSubmits: 1, wantTaken: 1, wantFlagsBuilt: 1,
		},
		{
			name: "a YAML file with dates the strict read rewrites", files: map[string]string{fileA: datedFlag},
			wantSubmits: 1, wantTaken: 1, wantFlagsBuilt: 1,
		},
		{
			name:           "a YAML file with an anchor, an alias and a merge key",
			files:          map[string]string{fileA: anchoredFlags},
			wantSubmits:    1,
			wantTaken:      1,
			wantFlagsBuilt: 3,
		},
		{
			name: "a YAML file with an unknown field",
			files: map[string]string{
				fileA: flagFile(1) + "u:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  zz: 1\n",
			},
			wantSubmits:    1,
			wantTaken:      1,
			wantFlagsBuilt: 2,
		},
		{
			name: "a YAML file that holds JSON text", files: map[string]string{fileA: jsonFlag},
			wantSubmits: 1, wantFlagsBuilt: 1,
		},
		{
			name: "a JSON file", files: map[string]string{"flags/a.json": jsonFlag},
			wantSubmits: 1, wantFlagsBuilt: 1,
		},
		{
			name: "a TOML file", files: map[string]string{
				"flags/a.toml": "[f]\n[f.variations]\na = 1\n[f.defaultRule]\nvariation = \"a\"\n",
			},
			wantSubmits: 1, wantFlagsBuilt: 1,
		},
		{
			name:           "two files, the trees of one fit the budget",
			files:          map[string]string{fileA: flagFile(1), fileB: otherFlag},
			heldTreeBytes:  len(flagFile(1)) + 2,
			wantSubmits:    1,
			wantTaken:      1,
			wantFlagsBuilt: 2,
		},
		{
			name: "a file that does not pass the checks", files: map[string]string{
				fileA: "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: \"later\"\n",
			},
			wantSubmits: 1,
		},
		{
			name:        "a file of two documents",
			files:       map[string]string{fileA: flagFile(1) + "---\n" + otherFlag},
			wantSubmits: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			cons := flagdata.New(
				&flagdata.Config{Applier: rec, Now: newFakeClock().Now, HeldTreeBytes: tt.heldTreeBytes},
			)

			for _, event := range []flagsource.Event{
				setEvent(setOne, setNoName, tt.files), pass(setOne),
			} {
				cons.Handle(t.Context(), &event)
			}

			contents := rec.all()
			require.Len(t, contents, tt.wantSubmits)

			content := contents[0]

			withTree, stats := buildAll(t, content)
			assert.Equal(t, tt.wantTaken, stats.TreesTaken, "the objects built from the tree of the validation")

			if tt.wantFlagsBuilt == 0 {
				assert.Empty(t, withTree, "a file that is refused serves nothing")
			} else {
				assert.Contains(t, withTree, "flagset one flags="+strconv.Itoa(tt.wantFlagsBuilt)+"\n")
			}

			// the same content again: the tree reads as it did, whatever the first build did to it
			again, statsAgain := buildAll(t, content)
			assert.Equal(t, withTree, again)
			assert.Equal(t, tt.wantTaken, statsAgain.TreesTaken)

			// the bytes alone give the same flags, statuses and unknown fields
			bare := &flagruntime.Content{
				Objects: maps.Clone(content.Objects), Generation: content.Generation, Revision: content.Revision,
			}

			for name, obj := range bare.Objects {
				obj.Tree = nil
				bare.Objects[name] = obj
			}

			parsed, bareStats := buildAll(t, bare)
			assert.Equal(t, parsed, withTree)
			assert.Zero(t, bareStats.TreesTaken)
		})
	}
}
