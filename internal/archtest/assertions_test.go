package archtest_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

const (
	portFile     = "port.go"
	typeClose    = "interface{Close() error}"
	typeCloser   = "io.Closer"
	portNotice   = "a port is asserted to another interface"
	inlineNotice = "an inline interface assertion hides an optional behaviour"

	nameViaSwitch = "viaSwitch"
	nameTwice     = "twice"
	fileAny       = "any.go"
	fileTwice     = "twice.go"
	fileCommon    = "common.go"
	fileWindows   = "win_windows.go"
	goosWindows   = "windows"
)

const portSource = `package fixture

import (
	"io"
	"net/http"
)

type Port interface{ Get() string }

type Any interface{}

func inline(p Port) bool {
	_, ok := p.(interface{ Close() error })
	return ok
}

func named(p Port) bool {
	_, ok := p.(io.Closer)
	return ok
}

func viaSwitch(p Port) bool {
	switch p.(type) {
	case io.Closer:
		return true
	case *impl:
		return false
	}

	return false
}

func concrete(p Port) bool {
	_, ok := p.(*impl)
	return ok
}

func stdlib(w http.ResponseWriter) bool {
	_, ok := w.(http.Flusher)
	return ok
}

func untyped(v Any) bool {
	_, ok := v.(io.Closer)
	return ok
}

func generic[T any](v any) bool {
	_, ok := v.(T)
	return ok
}

type impl struct{}

func (*impl) Get() string { return "" }
`

const anySource = `package fixture

import "io"

type Port interface{ Get() string }

type Both interface {
	Port
}

func convert(p Port) bool {
	_, ok := any(p).(io.Closer)
	return ok
}

func parens(p Port) bool {
	_, ok := (any((p))).(io.Closer)
	return ok
}

func emptyLiteral(p Port) bool {
	_, ok := interface{}(p).(io.Closer)
	return ok
}

func viaSwitch(p Port) bool {
	switch any(p).(type) {
	case io.Closer:
		return true
	}

	return false
}

func constrained[P Port](p P) bool {
	_, ok := any(p).(io.Closer)
	return ok
}

func embedded[P interface{ Port }](p P) bool {
	_, ok := any(p).(io.Closer)
	return ok
}

func target[T any](p Port) bool {
	_, ok := any(p).(T)
	return ok
}

func notAPort(v io.Reader) bool {
	_, ok := any(v).(io.Closer)
	return ok
}

func plain[T any](v T) bool {
	_, ok := any(v).(io.Closer)
	return ok
}
`

// nestedSource is split so that the spelling of the constraint, an interface in an interface, is not a repeated word.
const nestedSource = "\nfunc nested[P interface{ " + "interface{ Port } }](p P) bool {\n" +
	"\t_, ok := any(p).(io.Closer)\n\treturn ok\n}\n"

// writeModule writes the files of a module called "fixture".
func writeModule(t *testing.T, files map[string]string) string {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module fixture\n\ngo 1.21\n"), 0o600))

	for name, content := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
	}

	return dir
}

// helperSource is the case the check cannot see: the port is handed to a helper that takes any and asserts there.
const helperSource = `package fixture

import "io"

type Port interface{ Get() string }

func helper(v any) bool {
	_, ok := v.(io.Closer)
	return ok
}

func use(p Port) bool { return helper(p) }
`

const twiceSource = `package fixture

import "io"

type Port interface{ Get() string }

func twice(p Port) bool {
	_, first := p.(io.Closer)
	_, second := p.(io.Closer)
	return first && second
}
`

// inlineIn is a file with one function, called name, that asserts its argument to an inline interface.
func inlineIn(name string) string {
	return "package fixture\n\nfunc " + name + "(v any) bool {\n" +
		"\t_, ok := v.(interface{ Close() error })\n\treturn ok\n}\n"
}

func TestCheckAssertions(t *testing.T) {
	t.Parallel()

	type want struct {
		File string
		Func string
		Type string
		Line int
	}

	tests := []struct {
		files        map[string]string
		builds       []archtest.Build
		name         string
		allow        []archtest.Allowed
		wantFindings []want
		wantMessages []string
		wantErr      bool
	}{
		{
			name:  "inline, named and switch assertions on a port are found, the rest is not",
			files: map[string]string{portFile: portSource},
			wantFindings: []want{
				{File: portFile, Line: 13, Func: "inline", Type: typeClose},
				{File: portFile, Line: 18, Func: "named", Type: typeCloser},
				{File: portFile, Line: 24, Func: nameViaSwitch, Type: typeCloser},
			},
			wantMessages: []string{
				"inline: " + inlineNotice,
				"named: fixture.Port is asserted to io.Closer: " + portNotice,
				"viaSwitch: fixture.Port is asserted to io.Closer: " + portNotice,
			},
		},
		{
			name:  "an allow-list entry silences its assertion only",
			files: map[string]string{portFile: portSource},
			allow: []archtest.Allowed{
				{File: portFile, Func: "inline", Type: typeClose, Group: archtest.GroupKept, Reason: "r"},
				{File: portFile, Func: "named", Type: typeCloser, Group: archtest.GroupKept, Reason: "r"},
			},
			wantFindings: []want{{File: portFile, Line: 24, Func: nameViaSwitch, Type: typeCloser}},
			wantMessages: []string{"viaSwitch: fixture.Port is asserted to io.Closer: " + portNotice},
		},
		{
			name:  "an entry that matches nothing is reported as stale",
			files: map[string]string{"clean.go": "package fixture\n\nfunc f() {}\n"},
			allow: []archtest.Allowed{
				{File: "clean.go", Func: "f", Type: typeCloser, Group: archtest.GroupKept, Reason: "r"},
			},
			wantFindings: []want{{Func: "f", Type: typeCloser}},
			wantMessages: []string{
				"stale allow-list entry: io.Closer in f of clean.go matches no assertion any more. Remove the entry",
			},
		},
		{
			name: "a generated file is not checked",
			files: map[string]string{"gen.go": "// Code generated by hand. DO NOT EDIT.\n\npackage fixture\n\n" +
				"func f(v any) bool {\n\t_, ok := v.(interface{ Close() error })\n\treturn ok\n}\n"},
			wantFindings: nil,
		},
		{
			name: "an inline assertion on any is found",
			files: map[string]string{
				fileAny: "package fixture\n\nfunc f(v any) bool {\n\t_, ok := v.(interface{ Close() error })\n\treturn ok\n}\n",
			},
			wantFindings: []want{{File: fileAny, Line: 4, Func: "f", Type: typeClose}},
			wantMessages: []string{"f: " + inlineNotice},
		},
		{
			name:  "an assertion through a conversion to any is found, in each spelling",
			files: map[string]string{fileAny: anySource + nestedSource},
			wantFindings: []want{
				{File: fileAny, Line: 12, Func: "convert", Type: typeCloser},
				{File: fileAny, Line: 17, Func: "parens", Type: typeCloser},
				{File: fileAny, Line: 22, Func: "emptyLiteral", Type: typeCloser},
				{File: fileAny, Line: 28, Func: nameViaSwitch, Type: typeCloser},
				{File: fileAny, Line: 36, Func: "constrained", Type: typeCloser},
				{File: fileAny, Line: 41, Func: "embedded", Type: typeCloser},
				{File: fileAny, Line: 46, Func: "target", Type: "T"},
				{File: fileAny, Line: 61, Func: "nested", Type: typeCloser},
			},
			wantMessages: []string{
				"convert: fixture.Port is asserted to io.Closer: " + portNotice,
				"parens: fixture.Port is asserted to io.Closer: " + portNotice,
				"emptyLiteral: fixture.Port is asserted to io.Closer: " + portNotice,
				"viaSwitch: fixture.Port is asserted to io.Closer: " + portNotice,
				"constrained: fixture.Port is asserted to io.Closer: " + portNotice,
				"embedded: fixture.Port is asserted to io.Closer: " + portNotice,
				"target: fixture.Port is asserted to T: " + portNotice,
				"nested: fixture.Port is asserted to io.Closer: " + portNotice,
			},
		},
		{
			name: "an inline interface in parentheses is found",
			files: map[string]string{
				fileAny: "package fixture\n\nfunc f(v any) bool {\n\t_, ok := v.((interface{ Close() error }))\n\treturn ok\n}\n",
			},
			wantFindings: []want{{File: fileAny, Line: 4, Func: "f", Type: typeClose}},
			wantMessages: []string{"f: " + inlineNotice},
		},
		{
			name: "a line directive does not move the reported line",
			files: map[string]string{
				fileAny: "package fixture\n\nfunc f(v any) bool {\n//line elsewhere.go:100\n" +
					"\t_, ok := v.(interface{ Close() error })\n\treturn ok\n}\n",
			},
			wantFindings: []want{{File: fileAny, Line: 5, Func: "f", Type: typeClose}},
			wantMessages: []string{"f: " + inlineNotice},
		},
		{
			name:         "a port handed to a helper that takes any is out of reach (left to review)",
			files:        map[string]string{"helper.go": helperSource},
			wantFindings: nil,
		},
		{
			name:  "a second assertion of a listed type in a function is reported",
			files: map[string]string{fileTwice: twiceSource},
			allow: []archtest.Allowed{
				{File: fileTwice, Func: nameTwice, Type: typeCloser, Group: archtest.GroupKept, Reason: "r"},
			},
			wantFindings: []want{{File: fileTwice, Line: 9, Func: nameTwice, Type: typeCloser}},
			wantMessages: []string{"twice: fixture.Port is asserted to io.Closer: " + portNotice},
		},
		{
			name:  "an entry with the right count silences every site it counts",
			files: map[string]string{fileTwice: twiceSource},
			allow: []archtest.Allowed{
				{File: fileTwice, Func: nameTwice, Type: typeCloser, Group: archtest.GroupKept, Reason: "r", Count: 2},
			},
			wantFindings: nil,
		},
		{
			name:  "an entry whose count is above the number of sites is reported",
			files: map[string]string{fileTwice: twiceSource},
			allow: []archtest.Allowed{
				{File: fileTwice, Func: nameTwice, Type: typeCloser, Group: archtest.GroupKept, Reason: "r", Count: 3},
			},
			wantFindings: []want{{Func: nameTwice, Type: typeCloser}},
			wantMessages: []string{
				"allow-list entry too high: io.Closer in twice of twice.go matches 2 assertion(s), the entry says 3",
			},
		},
		{
			name: "a file of another operating system is scanned, and a site that two builds see is reported once",
			files: map[string]string{
				fileCommon:  inlineIn("c"),
				fileWindows: inlineIn("w"),
			},
			builds: []archtest.Build{{}, {GOOS: goosWindows}, {Tags: []string{"x"}}},
			wantFindings: []want{
				{File: fileCommon, Line: 4, Func: "c", Type: typeClose},
				{File: fileWindows, Line: 4, Func: "w", Type: typeClose},
			},
			wantMessages: []string{"c: " + inlineNotice, "w: " + inlineNotice},
		},
		{
			name: "another build is read by syntax: a module interface is found, a concrete type and a library one are not",
			files: map[string]string{
				fileCommon: "package fixture\n\ntype Port interface{ Get() string }\n\ntype impl struct{}\n",
				fileWindows: "package fixture\n\nimport \"io\"\n\n" +
					"func port(v any) bool {\n\t_, ok := v.(Port)\n\treturn ok\n}\n\n" +
					"func concrete(v any) bool {\n\t_, ok := v.(*impl)\n\treturn ok\n}\n\n" +
					"func library(v any) bool {\n\t_, ok := v.(io.Closer)\n\treturn ok\n}\n",
			},
			builds:       []archtest.Build{{}, {GOOS: goosWindows}},
			wantFindings: []want{{File: fileWindows, Line: 6, Func: "port", Type: "fixture.Port"}},
			wantMessages: []string{"port: fixture.Port is an interface of the module"},
		},
		{
			name:    "a package that does not type-check is an error",
			files:   map[string]string{"bad.go": "package fixture\n\nvar x int = \"s\"\n"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := writeModule(t, tt.files)

			builds := tt.builds
			if builds == nil {
				builds = []archtest.Build{{}}
			}

			findings, err := archtest.CheckAssertions(t.Context(), dir, builds, tt.allow)
			if tt.wantErr {
				require.ErrorIs(t, err, archtest.ErrLoad)

				return
			}

			require.NoError(t, err)

			var got []want

			var messages []string

			for _, f := range findings {
				got = append(got, want{File: f.File, Line: f.Line, Func: f.Func, Type: f.Type})
				messages = append(messages, f.Message)
			}

			assert.Equal(t, tt.wantFindings, got)
			require.Len(t, messages, len(tt.wantMessages))

			for i, prefix := range tt.wantMessages {
				assert.Contains(t, messages[i], prefix)
			}
		})
	}
}

// TestCheckAssertions_Environment runs without t.Parallel: it sets the environment of the go command.
func TestCheckAssertions_Environment(t *testing.T) {
	tests := []struct {
		files     map[string]string
		name      string
		env       string
		wantLines []int
	}{
		{
			name: "GOFLAGS=-race of the caller does not hide a file that the race tag excludes",
			env:  "-race",
			files: map[string]string{
				"port.go": "package fixture\n\ntype Port interface{ Get() string }\n",
				"norace.go": "//go:build !race\n\npackage fixture\n\nimport \"io\"\n\n" +
					"func f(p Port) bool {\n\t_, ok := p.(io.Closer)\n\treturn ok\n}\n",
			},
			wantLines: []int{8},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("GOFLAGS", tt.env)

			findings, err := archtest.CheckAssertions(t.Context(), writeModule(t, tt.files), []archtest.Build{{}}, nil)
			require.NoError(t, err)

			var got []int

			for _, f := range findings {
				got = append(got, f.Line)
			}

			assert.Equal(t, tt.wantLines, got)
		})
	}
}

func TestFinding_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		want    string
		finding archtest.Finding
	}{
		{
			name:    "with a position",
			finding: archtest.Finding{File: "a/b.go", Line: 7, Message: "m"},
			want:    "a/b.go:7: m",
		},
		{name: "without a position", finding: archtest.Finding{Message: "m"}, want: "m"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.finding.String())
		})
	}
}
