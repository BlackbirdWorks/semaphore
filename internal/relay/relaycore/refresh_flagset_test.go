package relaycore_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// RefreshFlagSet looks at the places of one flag set only, not at the places of the other flag sets: a flag set that is
// public (no key) is looked for in the places of the public flag sets, a keyed one in its own place.
func TestCore_RefreshFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		flagSet string
		// wantPlaces are the places that the call looked at.
		wantPlaces []string
	}{
		{name: "a keyless flag set", flagSet: "pub-a", wantPlaces: []string{"src/one/"}},
		{name: "another keyless flag set", flagSet: "pub-b", wantPlaces: []string{"src/two/"}},
		{name: "a keyed flag set", flagSet: "keyed-c", wantPlaces: []string{"src/three/"}},
		{name: "the public flag set", flagSet: "@public", wantPlaces: []string{"src/one/", "src/two/"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				harness := startPlaces(t)
				attempts := func() map[string]uint64 {
					out := map[string]uint64{}
					for _, one := range harness.core.Status().FlagSources.Source.Sources {
						out[one.Source] = one.Attempts
					}

					return out
				}

				before := attempts()

				_, err := harness.core.RefreshFlagSet(t.Context(), tt.flagSet)
				require.NoError(t, err)

				var moved []string

				for place, count := range attempts() {
					if count > before[place] {
						moved = append(moved, place)
					}
				}

				slices.Sort(moved)
				assert.Equal(t, tt.wantPlaces, moved)
			})
		})
	}
}

// startPlaces starts a core on three places: two flag sets without a key, one with a key.
func startPlaces(t *testing.T) *rig {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)
	conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
	entries := make([]string, 0, 3)

	for _, prefix := range []string{"one/", "two/", "three/"} {
		entries = append(entries, "    - {connection: src, prefix: "+prefix+"}\n")
	}

	for _, one := range []struct{ prefix, name, keys string }{
		{"one", "pub-a", publicSetYAML}, {"two", "pub-b", publicSetYAML}, {"three", "keyed-c", "apiKeys: [key-c]\n"},
	} {
		flags := fmt.Sprintf("flags/%s.yaml", one.name)
		doc := "name: " + one.name + "\n" + one.keys + "flags:\n  - {key: " + flags + "}\n"

		put(flags, []byte(strings.Replace(string(flagsYAML(1)), flagName, one.name, 1)))
		put(one.prefix+"/"+one.name+".yaml", []byte(doc))
	}

	harness := startFlags(t, conns+quietTail(strings.Join(entries, ""), ""), secretOptions(nil),
		&flagStore{bubble: true})
	// the three sources are independent: how many generations the first pull took depends on the order of their
	// answers, so the test counts from the generation that is served once every source reported.
	harness.awaitFirstPull(t)

	require.Len(t, harness.core.Holder().Load().Status.FlagSets, 3)

	return harness
}
