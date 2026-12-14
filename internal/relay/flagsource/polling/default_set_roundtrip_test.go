package polling_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// The flag set of the bootstrap file is handed on as the text of a flag set file: what it holds comes back as it was
// configured, whatever the characters are (a string that starts with a tab or a blank line is not written as a block
// scalar that the reader refuses or changes).
func TestSource_Poll_DefaultFlagSetKeepsStrings(t *testing.T) {
	t.Parallel()

	for index, text := range []string{
		"\ta\nb", "\n\nx", " a\nb", "a\n\tb", "x\n", "\tkey", "k: v #c", "- a", " ",
		"a\u0080b", "a\u0085b", "a\u009fb", "\x7f", "a\ufffeb", "a\uffffb",
	} {
		t.Run(fmt.Sprintf("string %d", index), func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{fileA: flagFile(1)})
			def := &flagsource.SetFile{
				Name: flagsource.DefaultFlagSetName, APIKeys: []string{text},
				Flags: []flagsource.Entry{{Connection: connSrc, Key: fileA}},
			}
			src := newSource(t, store, func(c *polling.Config) { c.Default = def })

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, flagsource.KindSet, events[0].Kind)

			got, err := flagsource.DecodeSetFile(events[0].Bytes)
			require.NoError(t, err)
			assert.Equal(t, []string{text}, got.APIKeys)
		})
	}
}
