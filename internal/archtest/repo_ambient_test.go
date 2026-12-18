package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The kinds of ambient read that production code takes from the process: each has a seam in the code (an injected
// getenv or lookup, a Hostname field, a logger in the context) that tests drive, so a direct read erodes the
// isolation of parallel tests.
const (
	ambientEnv      = "environment variable of the process"
	ambientHostname = "host name of the machine"
	ambientLogger   = "default logger of the process"

	importOS      = "os"
	importSlog    = "log/slog"
	importSyscall = "syscall"

	nameError = "Error"

	fileRelayApp = "cmd/relayproxy/relayapp/relay.go"

	reasonEnvDefault = "the fallback of an injected getenv or lookup: the process environment is read here only when " +
		"the caller gives none (the relay injects its own, see storebuild.GCS and storebuild.ConfigMap)"
	reasonEnvEdge = "the edge of the program: the process environment is handed down from here"
	reasonHostDef = "the default of the Hostname field: the name of the machine is read only when the caller sets none"
	reasonOtelEnv = "the one default of the getenv of the OpenTelemetry service (envReader), and four Setenv or " +
		"Unsetenv calls that hand the settings to the OpenTelemetry SDK, which reads only the process environment"
	reasonCertHost    = "the default of the Hostname function of the certificate config"
	reasonLogFallback = "logctx.From falls back to the default logger when the context carries none: the one place " +
		"of that fallback"
)

// ambientSite is a product file that may read an ambient value directly: the references it holds, and why.
type ambientSite struct {
	reason string
	count  int
}

// ambientAllowed is every product file that may read the ambient value directly, by file and kind. Everything else
// takes the value from its caller. The count is measured by the guard: it only shrinks.
func ambientAllowed() map[[2]string]ambientSite {
	return map[[2]string]ambientSite{
		{"cmd/cli/config/config.go", ambientEnv}:                                       {reasonEnvEdge, 1},
		{"cmd/cli/helper/print_output.go", ambientEnv}:                                 {reasonEnvEdge, 2},
		{"cmd/cli/main.go", ambientEnv}:                                                {reasonEnvEdge, 1},
		{"cmd/cli/segment/deps.go", ambientEnv}:                                        {reasonEnvEdge, 1},
		{"cmd/relayproxy/main.go", ambientEnv}:                                         {reasonEnvEdge, 1},
		{fileRelayApp, ambientEnv}:                                                     {reasonEnvDefault, 1},
		{"internal/relay/api/opentelemetry/otel.go", ambientEnv}:                       {reasonOtelEnv, 5},
		{"internal/relay/flagsource/objectstore/configmapstore/access.go", ambientEnv}: {reasonEnvDefault, 1},
		{"internal/relay/flagsource/objectstore/gcsstore/gcsstore.go", ambientEnv}:     {reasonEnvDefault, 1},
		{fileRelayApp, ambientHostname}:                                                {reasonHostDef, 1},
		{"exporter/common.go", ambientHostname}:                                        {reasonHostDef, 1},
		{"exporter/webhookexporter/exporter.go", ambientHostname}:                      {reasonHostDef, 1},
		{"internal/relay/tlscert/selfsigned.go", ambientHostname}:                      {reasonCertHost, 1},
		{"notifier/discordnotifier/notifier.go", ambientHostname}:                      {reasonHostDef, 1},
		{"notifier/microsoftteamsnotifier/notifier.go", ambientHostname}:               {reasonHostDef, 1},
		{"notifier/slacknotifier/notifier.go", ambientHostname}:                        {reasonHostDef, 1},
		{"notifier/webhooknotifier/notifier.go", ambientHostname}:                      {reasonHostDef, 1},
		{"pkgs/logctx/logctx.go", ambientLogger}:                                       {reasonLogFallback, 1},
	}
}

// ambientFuncs are the functions of a package that read an ambient value, by import path.
func ambientFuncs() map[string]map[string]string {
	return map[string]map[string]string{
		importOS: {
			"Getenv": ambientEnv, "LookupEnv": ambientEnv, "Setenv": ambientEnv, "Unsetenv": ambientEnv,
			"Environ": ambientEnv, "ExpandEnv": ambientEnv, "Clearenv": ambientEnv, "Hostname": ambientHostname,
		},
		importSyscall: {"Getenv": ambientEnv},
		// the functions of the package use the default logger, and SetDefault changes it
		importSlog: {
			"Default": ambientLogger, "SetDefault": ambientLogger, "Info": ambientLogger, "Warn": ambientLogger,
			nameError: ambientLogger, "Debug": ambientLogger, "Log": ambientLogger, "LogAttrs": ambientLogger,
			"With": ambientLogger,
		},
	}
}

// ambientImports tells the files that import a watched package under another name or with a dot: the guard does not
// follow them, so it refuses them.
func ambientImports(file *ast.File) (map[string]string, []string) {
	names := map[string]string{}

	var refused []string

	for _, spec := range file.Imports {
		importPath, _ := strconv.Unquote(spec.Path.Value)
		if _, watched := ambientFuncs()[importPath]; !watched {
			continue
		}

		switch {
		case spec.Name == nil:
			names[filepath.Base(importPath)] = importPath
		case spec.Name.Name == "_":
		default:
			refused = append(refused, importPath+" as "+spec.Name.Name)
		}
	}

	return names, refused
}

// ambientReadsIn counts the references to the watched functions in a file, by kind: a call, a method value
// (f := [os.Getenv]), a function passed as an argument and a package variable (var getenv = [os.Getenv]) all count.
func ambientReadsIn(fset *token.FileSet, file *ast.File) (map[string][]int, []string) {
	names, refused := ambientImports(file)
	lines := map[string][]int{}

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		pkg, isIdent := sel.X.(*ast.Ident)
		if !isIdent || pkg.Obj != nil {
			return true
		}

		if kind, found := ambientFuncs()[names[pkg.Name]][sel.Sel.Name]; found {
			lines[kind] = append(lines[kind], fset.Position(sel.Pos()).Line)
		}

		return true
	})

	return lines, refused
}

// ambientReads counts, per file and kind, the ambient reads of the non-test code of root, and lists the aliased
// imports.
func ambientReads(t *testing.T, root string) (map[[2]string][]int, []string) {
	t.Helper()

	skipped := clientSkipped()
	found := map[[2]string][]int{}

	var refused []string

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) {
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}

		fset := token.NewFileSet()

		file, parseErr := parser.ParseFile(fset, path, nil, parser.ParseComments)
		require.NoError(t, parseErr)

		// a generated file is no code that anyone writes: the guards of the repository skip it
		if ast.IsGenerated(file) {
			return nil
		}

		lines, bad := ambientReadsIn(fset, file)
		for kind, at := range lines {
			found[[2]string{rel, kind}] = at
		}

		for _, entryBad := range bad {
			refused = append(refused, rel+": "+entryBad)
		}

		return nil
	})
	require.NoError(t, err)

	return found, refused
}

// TestAmbient_Repository fails when a product file reads the environment of the process ([os.Getenv], LookupEnv,
// Setenv, Unsetenv, Environ), the name of the machine ([os.Hostname]) or the default logger ([slog.Default]) directly,
// except the files of the allow-list (each with its reason and its number of references). The value comes from the
// caller: an injected getenv, a Hostname field, the logger of the context.
//
// Caught: a call, a method value, a function passed or stored (var getenv = [os.Getenv], the declaration is the
// site). Refused: an aliased or dot import of os or log/slog. Not caught: a wrapper in another package, which is
// found at the one place where it reads the value (its own entry), and a read through reflection or cgo.
func TestAmbient_Repository(t *testing.T) {
	t.Parallel()

	found, refused := ambientReads(t, "../..")

	assert.Empty(t, refused, "import os and log/slog under their own names: the guard does not follow an alias")

	want := map[[2]string]int{}

	for key, site := range ambientAllowed() {
		assert.NotEmpty(t, site.reason, key[0])

		want[key] = site.count
	}

	for _, problem := range ambientProblems(want, found) {
		assert.Fail(t, problem)
	}
}

// ambientProblems is the difference between the list and what the scan found, one line for each file and kind that
// differs: for an increase, the line of each read and what to do; for a decrease, where to lower the count.
func ambientProblems(want map[[2]string]int, found map[[2]string][]int) []string {
	var problems []string

	keys := map[[2]string]bool{}
	for key := range want {
		keys[key] = true
	}

	for key := range found {
		keys[key] = true
	}

	for key := range keys {
		got, listed := len(found[key]), want[key]

		switch {
		case got > listed:
			places := make([]string, 0, got)
			for _, line := range found[key] {
				places = append(places, key[0]+":"+strconv.Itoa(line))
			}

			problems = append(
				problems,
				fmt.Sprintf("%s: %d reads of the %s, the list says %d (%s): take the value from "+
					"the injected getenv or lookup, the Hostname field or the logger of the context", key[0], got, key[1],
					listed, strings.Join(places, ", ")),
			)
		case got < listed:
			problems = append(problems, fmt.Sprintf("%s: %d reads of the %s, the list says %d: lower the count (or "+
				"remove the entry when it is 0) in ambientAllowed", key[0], got, key[1], listed))
		}
	}

	slices.Sort(problems)

	return problems
}

// The checker counts every reference, refuses an aliased or dot import, and ignores a shadowing variable.
func TestAmbient_Checker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		src         string
		wantEnv     int
		wantHost    int
		wantLogger  int
		wantRefused int
	}{
		{name: "getenv call", src: "import \"os\"\nfunc f() { _ = os.Getenv(\"A\") }", wantEnv: 1},
		{
			name:    "lookup, set, unset, environ",
			wantEnv: 4,
			src: "import \"os\"\nfunc f() { os.LookupEnv(\"A\"); os.Setenv(\"A\", \"\"); " +
				"os.Unsetenv(\"A\"); _ = os.Environ() }",
		},
		{name: "hostname", src: "import \"os\"\nfunc f() { _, _ = os.Hostname() }", wantHost: 1},
		{name: "default logger", src: "import \"log/slog\"\nfunc f() { _ = slog.Default() }", wantLogger: 1},
		{name: "method value", src: "import \"os\"\nfunc f() { g := os.Getenv; _ = g(\"A\") }", wantEnv: 1},
		{name: "package variable", src: "import \"os\"\nvar getenv = os.Getenv", wantEnv: 1},
		{
			name: "wrapper in the package", wantEnv: 1,
			src: "import \"os\"\nfunc env(k string) string { return os.Getenv(k) }\nfunc f() { _ = env(\"A\") }",
		},
		{
			name: "function value as an argument", wantLogger: 1,
			src: "import \"log/slog\"\nfunc h(func() *slog.Logger) {}\nfunc f() { h(slog.Default) }",
		},
		{
			name:       "package functions of slog",
			wantLogger: 8,
			src: "import \"log/slog\"\nfunc f() { slog.Info(\"\"); slog.Warn(\"\"); slog.Error(\"\"); slog.Debug(\"\"); " +
				"slog.Log(nil, 0, \"\"); slog.LogAttrs(nil, 0, \"\"); _ = slog.With(); slog.SetDefault(nil) }",
		},
		{
			name: "slog types and constructors",
			src:  "import \"log/slog\"\nfunc f() { _ = slog.New(nil); _ = slog.LevelInfo }",
		},
		{name: "syscall getenv", src: "import \"syscall\"\nfunc f() { _, _ = syscall.Getenv(\"A\") }", wantEnv: 1},
		{
			name:    "expand and clear",
			src:     "import \"os\"\nfunc f() { _ = os.ExpandEnv(\"$A\"); os.Clearenv() }",
			wantEnv: 2,
		},
		{name: "other functions", src: "import \"os\"\nfunc f() { _, _ = os.ReadFile(\"a\"); _ = os.Args }"},
		{name: "local variable named os", src: "func f() { os := struct{ Getenv func() }{}; os.Getenv() }"},
		{name: "aliased import", src: "import e \"os\"\nfunc f() { _ = e.Getenv(\"A\") }", wantRefused: 1},
		{name: "dot import", src: "import . \"os\"\nfunc f() { _ = Getenv(\"A\") }", wantRefused: 1},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			file, err := parser.ParseFile(token.NewFileSet(), "p.go", "package p\n\n"+tcase.src, 0)
			require.NoError(t, err)

			lines, refused := ambientReadsIn(token.NewFileSet(), file)

			assert.Len(t, lines[ambientEnv], tcase.wantEnv)
			assert.Len(t, lines[ambientHostname], tcase.wantHost)
			assert.Len(t, lines[ambientLogger], tcase.wantLogger)
			assert.Len(t, refused, tcase.wantRefused)
		})
	}
}

// The message names the file, the kind and the counts, gives the line of every read for an increase, and says where to
// lower the list for a decrease; a file that matches is not named.
func TestAmbient_Problems(t *testing.T) {
	t.Parallel()

	want := map[[2]string]int{
		{"one.go", ambientEnv}: 1, {"two.go", ambientEnv}: 2, {"three.go", ambientHostname}: 1,
	}
	found := map[[2]string][]int{
		{"one.go", ambientEnv}: {4}, {"two.go", ambientEnv}: {3, 9, 12}, {"four.go", ambientLogger}: {7},
	}

	got := ambientProblems(want, found)

	wantProblems := []string{
		"two.go: 3 reads of the environment variable of the process, the list says 2 (two.go:3, two.go:9, " +
			"two.go:12): take the " +
			"value from the injected getenv or lookup, the Hostname field or the logger of the context",
		"three.go: 0 reads of the host name of the machine, the list says 1: lower the count (or remove the entry when it " +
			"is 0) in ambientAllowed",
		"four.go: 1 reads of the default logger of the process, the list says 0 (four.go:7): take the value from the " +
			"injected getenv or lookup, the Hostname field or the logger of the context",
	}

	slices.Sort(wantProblems)

	assert.Equal(t, wantProblems, got)
}
