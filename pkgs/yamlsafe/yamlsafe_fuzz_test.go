package yamlsafe_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

// FuzzUnmarshal holds the guarded YAML reader to its promise: no panic leaves it, and no document of any bytes
// makes the YAML library panic (yamlsafe.ErrPanic is a defect of the library or of a type, never a bad file). A read
// that works gives the same value when it is read again.
func FuzzUnmarshal(f *testing.F) {
	for _, seed := range []string{
		"", "a: 1\n", "a: {variations: {v: 1}, defaultRule: {variation: v}}\n", "- 1\n- 2\n",
		"a: &x {b: 1}\nc: *x\nd: {<<: *x}\n", "a: &a [*a]\n", "? [a]\n: b\n", "a: !!binary x\n", "a: !!str\n",
		"---\na: 1\n---\nb: 2\n", "[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[", "a: .nan\nb: -.inf\nc: 0x1f\nd: 0o17\n",
		"{a: 1, a: 2}", "\xef\xbb\xbfa: 1", "a: |\n  x\n b\n", "~: ~\n", "a: 2026-01-01T00:00:00Z\n",
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			t.Skip()
		}

		var first any

		err := yamlsafe.Unmarshal(data, &first)
		require.NotErrorIs(t, err, yamlsafe.ErrPanic, "the YAML reader panicked")

		if err != nil {
			return
		}

		var second any

		require.NoError(t, yamlsafe.Unmarshal(data, &second))
		assert.Equal(t, 0, compareNaN(first, second), "two reads of the same bytes differ")
	})
}

// compareNaN is 0 when a and b hold the same text form: NaN never equals itself, so values are compared as text.
func compareNaN(a, b any) int {
	if fmt.Sprint(a) == fmt.Sprint(b) {
		return 0
	}

	return 1
}
