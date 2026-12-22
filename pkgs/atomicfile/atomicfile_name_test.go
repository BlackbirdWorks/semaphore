package atomicfile_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/atomicfile"
)

// The temporary name holds the target name cut at a character boundary: a stale temporary file of that valid name is
// found (and removed) by the next write, so the name is never cut inside a character.
func TestWrite_TempNameCutOnCharacters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		base string
		// kept is the part of the base that the temporary name holds: at most 100 bytes, whole characters.
		kept string
	}{
		{name: "two-byte characters", base: "a" + strings.Repeat("é", 60), kept: "a" + strings.Repeat("é", 49)},
		{name: "three-byte characters", base: strings.Repeat("€", 40), kept: strings.Repeat("€", 33)},
		{name: "four-byte characters", base: strings.Repeat("\U0001F600", 30), kept: strings.Repeat("\U0001F600", 25)},
		{name: "an ascii name", base: strings.Repeat("a", 120), kept: strings.Repeat("a", 100)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.True(t, utf8.ValidString(tt.kept))

			dir := t.TempDir()
			target := filepath.Join(dir, tt.base)
			stale := filepath.Join(dir, "."+tt.kept+".tmp-1-0123abcd")

			require.NoError(t, os.WriteFile(stale, []byte("old"), 0o600))

			//idioms:allow wallclock: compares file mtime against real OS filesystem clock
			old := time.Now().Add(-3 * time.Hour)
			require.NoError(t, os.Chtimes(stale, old, old))

			require.NoError(t, atomicfile.Write(target, []byte("new"), 0o600))

			assert.NoFileExists(t, stale, "the stale file of this target is removed")

			got, err := os.ReadFile(target)
			require.NoError(t, err)
			assert.Equal(t, "new", string(got))
		})
	}
}

// A leftover that an earlier version made, with the name cut inside a character, is removed by the next write too.
func TestWrite_RemovesLeftoversOfTheEarlierNaming(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		base string
		// legacy is the part of the base that the earlier naming kept: 100 bytes, the last character cut.
		legacy string
	}{
		{
			name:   "two-byte characters",
			base:   "a" + strings.Repeat("é", 60),
			legacy: "a" + strings.Repeat("é", 49) + "\xc3",
		},
		{name: "three-byte characters", base: strings.Repeat("€", 40), legacy: strings.Repeat("€", 33) + "\xe2"},
		{
			name:   "four-byte characters",
			base:   "a" + strings.Repeat("\U0001F600", 30),
			legacy: "a" + strings.Repeat("\U0001F600", 24) + "\xf0\x9f\x98",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.False(t, utf8.ValidString(tt.legacy))

			dir := t.TempDir()
			stale := filepath.Join(dir, "."+tt.legacy+".tmp-1-0123abcd")

			// a file system that refuses a name that is not valid UTF-8 never held such a leftover
			err := os.WriteFile(stale, []byte("old"), 0o600)
			if err != nil {
				t.Skipf("the file system refuses the name: %v", err)
			}

			//idioms:allow wallclock: compares file mtime against real OS filesystem clock
			old := time.Now().Add(-3 * time.Hour)
			require.NoError(t, os.Chtimes(stale, old, old))

			require.NoError(t, atomicfile.Write(filepath.Join(dir, tt.base), []byte("new"), 0o600))

			assert.NoFileExists(t, stale, "the leftover of the earlier naming is removed")
		})
	}
}
