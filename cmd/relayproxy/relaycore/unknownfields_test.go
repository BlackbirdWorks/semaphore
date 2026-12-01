package relaycore_test

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The unknown fields of the flag files are logged once for a kind when the count or the paths change, the paths are
// capped, no value is ever logged, and a kind that has none again logs that it is cleared.
func TestCore_UnknownFieldsLoggedOnChange(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)

	logs := &syncBuffer{}
	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	deps.Logger = slog.New(slog.NewTextHandler(logs, nil))

	const secretValue = "never-log-this-secret"

	var extraA, extraB strings.Builder

	for i := range 6 {
		fmt.Fprintf(&extraA, "  extraFlagA%02d: %s\n", i, secretValue)
		fmt.Fprintf(&extraB, "  extraFlagB%02d: %s\n", i, secretValue)
	}

	flagFile := func(name, extra string, value int) []byte {
		return []byte(
			name + ":\n" + extra + fmt.Sprintf("  variations:\n    v: %d\n  defaultRule:\n    variation: v\n", value),
		)
	}

	put("flags/a.yaml", flagFile(flagName, extraA.String(), 1))
	put("flags/b.yaml", flagFile("g", extraB.String(), 1))
	put(
		"flagsets/one.yaml",
		[]byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"),
	)

	conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"

	harness.start(t, parse(t, conns+flagTail("    - {connection: src, prefix: flagsets/}\n", ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	// twelve fields in two flag files: one line for the kind, the paths capped at ten
	text := logs.String()
	assert.NotContains(t, text, secretValue)
	assert.Equal(t, 1, strings.Count(text, `msg="unknown fields in flag files and segments files"`))
	assert.Contains(t, text, `kind=flags count=12`)

	assert.Equal(t, 10, strings.Count(text, ".extraFlag"), "ten of the twelve paths are logged")

	// a pass that finds the same files logs nothing more
	harness.poll(t)
	assert.Equal(t, 1, strings.Count(logs.String(), `msg="unknown fields in flag files and segments files"`))

	// a file that changes is another object (its name holds its checksum), so its paths are new: the line comes again
	put("flags/a.yaml", flagFile(flagName, extraA.String(), 2))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	assert.Equal(t, 2, strings.Count(logs.String(), `msg="unknown fields in flag files and segments files"`))

	// files without unknown fields: cleared, once
	put("flags/a.yaml", flagFile(flagName, "", 3))
	put("flags/b.yaml", flagFile("g", "", 3))
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	assert.Equal(t, 1, strings.Count(logs.String(), `msg="unknown fields cleared in flag files and segments files"`))
}
