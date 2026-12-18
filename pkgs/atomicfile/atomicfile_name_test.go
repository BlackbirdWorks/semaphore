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
		{name: "three-byte characters", base: strings.Repeat("日", 40), kept: strings.Repeat("日", 33)},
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
