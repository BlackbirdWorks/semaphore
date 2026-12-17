package archtest_test

import (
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

	importOS   = "os"
	importSlog = "log/slog"

	fileRelayApp = "cmd/relayproxy/relayapp/relay.go"

	reasonEnvDefault = "the default of an injected getenv or lookup: the process environment is read here only when " +
		"the caller gives none"
	reasonEnvEdge = "the edge of the program: the process environment is handed down from here"
	reasonHostDef = "the default of the Hostname field: the name of the machine is read only when the caller sets none"
	reasonOtelEnv = "two defaults of the getenv of the OpenTelemetry service, and four Setenv or Unsetenv calls that " +
		"hand the settings to the OpenTelemetry SDK, which reads only the process environment"
	reasonCertHost    = "the default of the Hostname function of the certificate config"
	reasonLogFallback = "logctx.From falls back to the default logger when the context carries none: the one place " +
		"of that fallback"
	reasonLogEdge = "the CLI puts the logger of the process into the context of the command once, at its edge"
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
		{"cmd/cli/main.go", ambientEnv}:                                                {reasonEnvEdge, 1},
		{"cmd/cli/segment/deps.go", ambientEnv}:                                        {reasonEnvEdge, 1},
		{"cmd/relayproxy/main.go", ambientEnv}:                                         {reasonEnvEdge, 1},
		{fileRelayApp, ambientEnv}:                                                     {reasonEnvDefault, 1},
		{"internal/relay/api/opentelemetry/otel.go", ambientEnv}:                       {reasonOtelEnv, 6},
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
		{"cmd/cli/evaluate/evaluate_cmd.go", ambientLogger}:                            {reasonLogEdge, 1},
		{"cmd/cli/helper/print_output.go", ambientLogger}:                              {reasonLogEdge, 1},
		{"pkgs/logctx/logctx.go", ambientLogger}:                                       {reasonLogFallback, 1},
	}
}

// ambientFuncs are the functions of a package that read an ambient value, by import path.
func ambientFuncs() map[string]map[string]string {
	return map[string]map[string]string{
		importOS: {
			"Getenv": ambientEnv, "LookupEnv": ambientEnv, "Setenv": ambientEnv, "Unsetenv": ambientEnv,
			"Environ": ambientEnv, "Hostname": ambientHostname,
		},
		importSlog: {"Default": ambientLogger},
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
func ambientReadsIn(file *ast.File) (map[string]int, []string) {
	names, refused := ambientImports(file)
	counts := map[string]int{}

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
			counts[kind]++
		}

		return true
	})

	return counts, refused
}

// ambientReads counts, per file and kind, the ambient reads of the non-test code of root, and lists the aliased
// imports.
func ambientReads(t *testing.T, root string) (map[[2]string]int, []string) {
	t.Helper()

	skipped := clientSkipped()
	found := map[[2]string]int{}

	var refused []string

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			hidden := strings.HasPrefix(entry.Name(), ".") && rel != "."
			if hidden || slices.Contains(skipped, rel) || entry.Name() == dirVendor {
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}

		file, parseErr := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		require.NoError(t, parseErr)

		counts, bad := ambientReadsIn(file)
		for kind, count := range counts {
			found[[2]string{rel, kind}] = count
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

	assert.Equal(t, want, found,
		"take the value from the caller (an injected getenv or lookup, a Hostname field, the logger of the context); "+
			"a default at the edge of the program may be listed in ambientAllowed with its reason")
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

			counts, refused := ambientReadsIn(file)

			assert.Equal(t, tcase.wantEnv, counts[ambientEnv])
			assert.Equal(t, tcase.wantHost, counts[ambientHostname])
			assert.Equal(t, tcase.wantLogger, counts[ambientLogger])
			assert.Len(t, refused, tcase.wantRefused)
		})
	}
}
