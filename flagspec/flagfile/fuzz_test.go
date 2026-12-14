package flagfile_test

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const fuzzMaxInput = 1 << 16

// FuzzParseConfig holds the flag file reader of the relay (the one the retrievers use) to: no panic and no hang in
// any of the three formats; a file that reads has its flags built and validated without a panic, and every error of
// the validation names a flag of the file; a YAML or TOML file that reads has no flag name twice at the top level,
// so those formats refuse a repeated flag (as GO Feature Flag does), where a JSON file that repeats a flag name
// still reads, the last one wins, and the linter reports the repeat; flags that read are written as JSON that reads
// to the same flag names.
func FuzzParseConfig(f *testing.F) {
	formats := []string{fileYAML, fileJSON, fileTOML}

	for _, pattern := range []string{"testdata/*.json", "testdata/*.toml", "testdata/*.yaml"} {
		files, err := filepath.Glob(pattern)
		require.NoError(f, err)

		for _, file := range files {
			content, readErr := os.ReadFile(file)
			require.NoError(f, readErr)

			for i := range formats {
				f.Add(content, uint8(i))
			}
		}
	}

	const flag = `{variations: {v: 1, w: 2}, defaultRule: {variation: v}}`

	for _, seed := range []struct {
		text   string
		format uint8
	}{
		{"a: " + flag + "\na: " + flag + "\n", 0},
		{`{"a":{"variations":{"v":1},"defaultRule":{"variation":"v"}},"a":{"variations":{"w":2}}}`, 1},
		{"[a.variations]\nv = 1\n[a.defaultRule]\nvariation = 'v'\n[a.variations]\nw = 2\n", 2},
		{"a: &a [*a, *a]\n", 0},
		{"a: &a [x, x]\nb: &b [*a, *a, *a, *a]\nc: &c [*b, *b, *b, *b, *b, *b, *b, *b, *b]\n", 0},
		{"a: &x " + flag + "\nb: *x\nc: {<<: *x, defaultRule: {variation: w}}\n", 0},
		{"a: {variations: {v: 1}, defaultRule: {variation: missing}}\n", 0},
		{"a: {variations: {v: 1}, targeting: [{query: 'a eq', variation: v}], defaultRule: {variation: v}}\n", 0},
		{"a: {variations: {v: 1}, defaultRule: {percentage: {v: 50, w: 60}}}\n", 0},
		{"\xef\xbb\xbfa: " + flag + "\n", 0},
		{"a: " + flag + "\n---\nb: " + flag + "\n", 0},
		{"? [a]\n: 1\n", 0},
		{"1: " + flag + "\n", 0},
		{"a: {variations: {v: .inf}, defaultRule: {variation: v}}\n", 0},
		{"a: {variations: {v: .nan, w: 1}, defaultRule: {variation: v}}\n", 0},
		{"[a.variations]\nv = nan\n[a.defaultRule]\nvariation = 'v'\n", 2},
		{"[a.variations]\nv = 1\n[a.defaultRule]\nvariation = 'v'\n[a.metadata]\nm = [inf]\n", 2},
		{aliasBomb(), 0},
	} {
		f.Add([]byte(seed.text), seed.format)
	}

	f.Fuzz(func(t *testing.T, data []byte, which uint8) {
		if len(data) > fuzzMaxInput {
			t.Skip()
		}

		format := formats[int(which)%len(formats)]

		var (
			flags map[string]dto.DTO
			err   error
		)

		require.NotPanics(t, func() { flags, err = flagfile.ParseConfig(data, format) })

		if err != nil {
			assert.Nil(t, flags)

			return
		}

		valid := checkBuilt(t, flags)

		if format != fileJSON {
			checkNoRepeat(t, data, format)
		}

		// a flag that validates is one every answer of the relay can carry: it is written as JSON, which has no
		// spelling for NaN and infinity (YAML and TOML do)
		written, err := jsonkit.Marshal(valid)
		require.NoError(t, err, "a flag that validates cannot be written as JSON")

		again, err := flagfile.ParseConfig(written, fileJSON)
		require.NoError(t, err, "flags that were read are written as JSON the reader refuses: %s", written)
		assert.Len(t, again, len(valid))

		for name := range valid {
			assert.Contains(t, again, name)
		}
	})
}

// aliasBomb is a flag file of about 600 bytes whose metadata expands to 9^9 values when its aliases are followed. The
// readers must refuse it, or read it small, within the time of the engine.
func aliasBomb() string {
	var text strings.Builder

	_, _ = text.WriteString("f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  metadata:\n")
	_, _ = text.WriteString("    x0: &a0 [" + strings.Repeat(`"lol",`, 8) + `"lol"]` + "\n")

	for level := 1; level < 9; level++ {
		fmt.Fprintf(&text, "    x%d: &a%d [%s*a%d]\n", level, level,
			strings.Repeat(fmt.Sprintf("*a%d,", level-1), 8), level-1)
	}

	return text.String()
}

// checkBuilt builds and validates the flags: no panic, and every error names a flag of the file. It gives the flags
// that validate.
func checkBuilt(t *testing.T, flags map[string]dto.DTO) map[string]dto.DTO {
	t.Helper()

	var problems []flagfile.FlagError

	require.NotPanics(t, func() { problems = flagfile.ValidateFlags(flags) })

	valid := maps.Clone(flags)

	for _, problem := range problems {
		require.Error(t, problem.Err)
		assert.Contains(t, flags, problem.Flag, "an error names a flag that the file does not have")
		delete(valid, problem.Flag)
	}

	for name := range flags {
		built := flags[name]

		assert.NotPanics(t, func() { _ = built.Convert() })
	}

	return valid
}

// checkNoRepeat holds a file that read to no flag name written twice at the top level.
func checkNoRepeat(t *testing.T, data []byte, format string) {
	t.Helper()

	for _, repeat := range flagfile.DuplicateNames(data, format) {
		if dup, ok := errors.AsType[*flagfile.DuplicateNameError](repeat.Err); ok {
			assert.NotEqual(t, 1, len(dup.Path), "a %s file that repeats a flag name reads", format)
		}
	}
}
