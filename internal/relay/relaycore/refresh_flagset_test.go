package relaycore_test

import (
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

)

// RefreshFlagSet looks at the places of one flag set only, not at the places of the other flag sets.
func TestCore_RefreshFlagSet(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)
		conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
		list := []string{"one/", "two/"}
		entries := make([]string, 0, len(list))

		for _, prefix := range list {
			entries = append(entries, "    - {connection: src, prefix: "+prefix+"}\n")
		}

		put("flags/a.yaml", flagsYAML(1))
		put("flags/b.yaml", flagsYAML(2))
		put("one/one.yaml", []byte(setFileOne))
		put("two/two.yaml", []byte("apiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"))

		harness := startFlags(t, conns+quietTail(strings.Join(entries, ""), ""), secretOptions(nil),
			&flagStore{bubble: true})
		harness.awaitGeneration(t, 1)

		status := harness.core.Holder().Load().Status
		require.Len(t, status.FlagSets, 2, "two flag sets from two places")

		attempts := func() map[string]uint64 {
			out := map[string]uint64{}
			for _, one := range harness.core.Status().FlagSources.Source.Sources {
				out[one.Source] = one.Attempts
			}

			return out
		}

		for name := range status.FlagSets {
			before := attempts()

			_, err := harness.core.RefreshFlagSet(t.Context(), name)
			require.NoError(t, err)

			after := attempts()
			moved := 0

			for place, count := range after {
				if count > before[place] {
					moved++
				}
			}

			assert.Equal(t, 1, moved, "the request for %s asked one place, not both", name)
		}
	})
}
