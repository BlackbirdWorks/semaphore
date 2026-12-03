package fixture_test

import (
	"embed"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	aTxt             = "a.txt"
	jsonErrorFixture = "jsonerror.txt"
	aMissingFile     = "a missing file"
	pTest            = "p/p_test.go"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// recorder is the test that a helper fails: it keeps what was reported and ends the helper like a failed test does.
type recorder struct {
	testing.TB

	failures []string
	mu       sync.Mutex
}

func (r *recorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (*recorder) FailNow() { runtime.Goexit() }

// failures runs check against a test that is not the real one and returns what the check reported.
func failures(t *testing.T, check func(tb testing.TB)) string {
	t.Helper()

	rec := &recorder{TB: t}
	done := make(chan struct{})

	go func() {
		defer close(done)

		check(rec)
	}()

	<-done

	rec.mu.Lock()
	defer rec.mu.Unlock()

	return strings.Join(rec.failures, "\n")
}

type document struct {
	Name  string `json:"name"  yaml:"name"`
	Count int    `json:"count" yaml:"count"`
}

func TestRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		fixture     string
		want        string
		wantFailure string
	}{
		{name: "a file", fixture: aTxt, want: "alpha\n"},
		{name: "a file in a directory", fixture: "nested/b.txt", want: "beta\n"},
		{name: aMissingFile, fixture: "missing.txt", wantFailure: "fixture \"missing.txt\" is not in the embedded"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got string

			failure := failures(t, func(tb testing.TB) {
				tb.Helper()
				got = fixture.ReadString(tb, fixturesFS, tt.fixture)
			})

			assert.Equal(t, tt.want, got)

			if tt.wantFailure == "" {
				assert.Empty(t, failure)
			} else {
				assert.Contains(t, failure, tt.wantFailure)
			}

			if tt.want != "" {
				assert.Equal(t, []byte(tt.want), fixture.Read(t, fixturesFS, tt.fixture))
			}
		})
	}
}

func TestJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		fixture     string
		wantFailure string
		want        document
	}{
		{name: "a document", fixture: "data.json", want: document{Name: "x", Count: 2}},
		{name: "a file that is not JSON", fixture: aTxt, wantFailure: "is not valid JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got document

			failure := failures(t, func(tb testing.TB) {
				tb.Helper()
				got = *fixture.JSON[document](tb, fixturesFS, tt.fixture)
			})

			assert.Equal(t, tt.want, got)
			assert.Contains(t, failure, tt.wantFailure)
		})
	}
}

func TestYAML(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		fixture     string
		wantFailure string
		want        document
	}{
		{name: "a document", fixture: "data.yaml", want: document{Name: "x", Count: 2}},
		{name: "a file that is not YAML", fixture: "broken.yaml", wantFailure: "is not valid YAML"},
		{name: aMissingFile, fixture: "missing.yaml", wantFailure: "is not in the embedded"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got document

			failure := failures(t, func(tb testing.TB) {
				tb.Helper()
				got = *fixture.YAML[document](tb, fixturesFS, tt.fixture)
			})

			assert.Equal(t, tt.want.Name, got.Name)
			assert.Contains(t, failure, tt.wantFailure)
		})
	}
}

func TestList(t *testing.T) {
	t.Parallel()

	assert.Equal(
		t,
		[]string{aTxt, "broken.yaml", "data.json", "data.yaml", jsonErrorFixture, "nested/b.txt"},
		fixture.List(t, fixturesFS),
	)
}

func TestAssert(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		fixture     string
		got         string
		wantFailure string
	}{
		{name: "the same text", fixture: aTxt, got: "alpha\n"},
		{name: "another text", fixture: aTxt, got: "gamma\n", wantFailure: "fixture \"a.txt\""},
		{
			name: "a JSON error with the verb cannot", fixture: jsonErrorFixture,
			got: "err=json: cannot unmarshal JSON string into Go int\n",
		},
		{
			name: "a JSON error with the verb unable to", fixture: jsonErrorFixture,
			got: "err=json: unable to unmarshal JSON string into Go int\n",
		},
		{name: aMissingFile, fixture: "missing.txt", got: "x", wantFailure: "is not in the embedded"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			failure := failures(t, func(tb testing.TB) {
				tb.Helper()
				fixture.Assert(tb, fixturesFS, tt.fixture, tt.got)
			})

			if tt.wantFailure == "" {
				assert.Empty(t, failure)
			} else {
				assert.Contains(t, failure, tt.wantFailure)
			}
		})
	}
}

// Assert rewrites the file of the source tree when the environment says so. Not parallel: the rows set the
// environment and the working directory.
func TestAssert_Environment(t *testing.T) {
	tests := []struct {
		name      string
		fixture   string
		wantFile  string
		wantExist string
		got       []byte
	}{
		{name: "a new file", fixture: "new.txt", got: []byte("fresh\n"), wantFile: "fresh\n", wantExist: "new.txt"},
		{
			name: "a file in a new directory", fixture: "deep/er/c.txt", got: []byte("c\n"), wantFile: "c\n",
			wantExist: "deep/er/c.txt",
		},
		{
			name: "a JSON error is written with the verb cannot", fixture: "jsonerr.txt",
			got: []byte("json: unable to marshal\n"), wantFile: "json: cannot marshal\n", wantExist: "jsonerr.txt",
		},
		{
			name:      "an existing file is replaced",
			fixture:   aTxt,
			got:       []byte("beta\n"),
			wantFile:  "beta\n",
			wantExist: aTxt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			t.Setenv(fixture.UpdateEnv, "1")

			// nothing is compared in update mode, whatever the embedded fixture holds
			fixture.Assert(t, fixturesFS, tt.fixture, tt.got)

			written, err := os.ReadFile(
				filepath.Join(dir, filepath.FromSlash(fixture.Dir), filepath.FromSlash(tt.wantExist)),
			)
			require.NoError(t, err)
			assert.Equal(t, tt.wantFile, string(written))
		})
	}
}

// layout is a source tree for CheckUsage: file name to content.
type layout map[string]string

// at is the path of a fixture of the package p of a layout.
func at(name string) string { return "p/" + fixture.Dir + "/" + name }

func TestCheckUsage(t *testing.T) {
	t.Parallel()

	embedLine := "//go:embed " + fixture.Dir + "\nvar fixturesFS embed.FS\n"

	tests := []struct {
		files       layout
		name        string
		wantFailure string
	}{
		{
			name: "every fixture is named by a test",
			files: layout{
				at(aTxt): "a", at("sub/b.txt"): "b",
				pTest: embedLine + `var _ = []string{"a.txt", "b.txt"}`,
			},
		},
		{name: "a tree without fixtures", files: layout{pTest: "package p_test"}},
		{
			name: "an unused fixture",
			files: layout{
				at(aTxt): "a", at("stale.txt"): "s",
				pTest: embedLine + `var _ = "a.txt"`,
			},
			wantFailure: "fixture stale.txt is used by no test",
		},
		{
			name: "fixtures that no test embeds",
			files: layout{
				at(aTxt): "a", pTest: `var _ = "a.txt"`,
			},
			wantFailure: "no test file embeds the fixtures",
		},
		{
			name: "a test that reads the directory by its path",
			files: layout{
				at(aTxt): "a",
				pTest:    embedLine + `var _ = "a.txt"` + "\nvar _, _ = os.ReadFile(\"" + fixture.Dir + "/a.txt\")",
			},
			wantFailure: "reads " + fixture.Dir + " by path",
		},
		{
			name: "a comment may name the directory",
			files: layout{
				at("a.txt"): "a",
				pTest:       embedLine + `var _ = "a.txt"` + "\n// the files are in " + fixture.Dir + "/a.txt",
			},
		},
		{
			name: "the other directories of testdata are not fixtures",
			files: layout{
				at(aTxt): "a", "p/testdata/other/x.txt": "x",
				pTest: embedLine + `var _ = "a.txt"`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()

			for name, content := range tt.files {
				file := filepath.Join(root, filepath.FromSlash(name))
				require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
				require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
			}

			failure := failures(t, func(tb testing.TB) {
				tb.Helper()
				fixture.CheckUsage(tb, root)
			})

			if tt.wantFailure == "" {
				assert.Empty(t, failure)
			} else {
				assert.Contains(t, failure, tt.wantFailure)
			}
		})
	}
}

// Every fixtures directory of the repository is embedded, used by a test of its package, and not read by path.
func TestCheckUsage_Repository(t *testing.T) {
	t.Parallel()

	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(root, "go.mod"))

	fixture.CheckUsage(t, root)
}
