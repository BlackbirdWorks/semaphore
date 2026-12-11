package fixture

import (
	"embed"
	jsonv2 "encoding/json/v2"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// Dir is the directory of the fixtures of a package, relative to the package, and the path to give to go:embed.
	Dir = "testdata/fixtures"
	// UpdateEnv is the environment variable that makes [Assert] rewrite the fixtures.
	UpdateEnv = "UPDATE_FIXTURES"

	dirMode  = 0o750
	fileMode = 0o600
)

// Read returns the bytes of the fixture name of the embedded directory; it fails the test when there is none.
func Read(tb testing.TB, fsys embed.FS, name string) []byte {
	tb.Helper()

	data, err := fsys.ReadFile(path.Join(Dir, name))
	require.NoError(tb, err, "fixture %q is not in the embedded %s; create it with %s=1 go test", name, Dir, UpdateEnv)

	return data
}

// ReadString is [Read] as a string.
func ReadString(tb testing.TB, fsys embed.FS, name string) string {
	tb.Helper()

	return string(Read(tb, fsys, name))
}

// JSON decodes the JSON fixture name into a new T; it fails the test when the file is missing or is not JSON of
// that shape.
func JSON[T any](tb testing.TB, fsys embed.FS, name string) *T {
	tb.Helper()

	var out T

	require.NoError(
		tb,
		jsonv2.Unmarshal(Read(tb, fsys, name), &out, jsonkit.Lenient()),
		"fixture %q is not valid JSON",
		name,
	)

	return &out
}

// YAML decodes the YAML fixture name into a new T; it fails the test when the file is missing or is not YAML of
// that shape.
func YAML[T any](tb testing.TB, fsys embed.FS, name string) *T {
	tb.Helper()

	var out T

	require.NoError(tb, yaml.Unmarshal(Read(tb, fsys, name), &out), "fixture %q is not valid YAML", name)

	return &out
}

// Normalize returns text with the wording of the JSON library fixed: encoding/json/v2 words the error of a value of
// the wrong type with "cannot" or with "unable to", chosen at random once for each process, and a fixture always says
// "json: cannot". [Assert] normalises what it compares; a test that hashes or records text before it reaches
// [Assert] must call Normalize first, with this one rule.
func Normalize(text string) string {
	return strings.ReplaceAll(text, "json: unable to ", "json: cannot ")
}

// Assert compares got with the fixture name. With UPDATE_FIXTURES set in the environment it writes got to the file
// in the source tree (the working directory of go test is the package directory) and compares nothing.
//
// encoding/json/v2 words the error of a value of the wrong type with "cannot" or with "unable to", chosen at random
// once for each process so that nobody depends on the text. A fixture always says "json: cannot", and got is read the
// same way, so that a fixture that holds such an error does not fail in one run out of two.
func Assert[T ~string | ~[]byte](tb testing.TB, fsys embed.FS, name string, got T) {
	tb.Helper()

	got = T(Normalize(string(got)))

	if os.Getenv(UpdateEnv) != "" {
		file := filepath.Join(filepath.FromSlash(Dir), filepath.FromSlash(name))

		require.NoError(tb, os.MkdirAll(filepath.Dir(file), dirMode))
		require.NoError(tb, os.WriteFile(file, []byte(got), fileMode))

		return
	}

	want := string(Read(tb, fsys, name))

	assert.Equal(tb, want, string(got), "fixture %q differs; if intended, run the test with %s=1 and commit the file",
		name, UpdateEnv)
}

// List returns the names of the fixtures of the embedded directory, in order.
func List(tb testing.TB, fsys embed.FS) []string {
	tb.Helper()

	var names []string

	require.NoError(tb, fs.WalkDir(fsys, Dir, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			names = append(names, file[len(Dir)+1:])
		}

		return nil
	}))

	return names
}
