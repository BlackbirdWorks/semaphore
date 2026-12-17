package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// repoRoot is the root of the repository, seen from this package.
	repoRoot = "../.."
	// poolDir is the one package of non-test code that may use a [sync.Pool]: the log handler keeps a bounded line buffer
	// that it takes and returns inside one call.
	poolDir = "pkgs/slogkit"
	// tracingDir is the one package of non-test code that may ask OpenTelemetry for the global tracer provider.
	tracingDir = "pkgs/tracing"

	syncPath = "sync"
	otelPath = "go.opentelemetry.io/otel"
)

// importedUses lists the uses of the names of the package importPath (pkg.Name) in the source of one file.
func importedUses(t *testing.T, path string, src any, importPath string, names ...string) []string {
	t.Helper()

	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	require.NoError(t, err)

	pkg := importAliases(t, file)[importPath]
	if pkg == "" {
		return nil
	}

	var found []string

	if pkg == "." {
		// a dot import: the names are used bare
		ast.Inspect(file, func(node ast.Node) bool {
			if ident, ok := node.(*ast.Ident); ok && slices.Contains(names, ident.Name) {
				found = append(found, "."+ident.Name)
			}

			return true
		})

		return found
	}

	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok || !slices.Contains(names, sel.Sel.Name) {
			return true
		}

		if ident, isIdent := sel.X.(*ast.Ident); isIdent && ident.Name == pkg {
			found = append(found, pkg+"."+sel.Sel.Name)
		}

		return true
	})

	return found
}

// repositoryUses lists the uses of the names of importPath in every non-test file of the repository outside skipDir.
func repositoryUses(t *testing.T, skipDir, importPath string, names ...string) []string {
	t.Helper()

	root := repoRoot

	var problems []string

	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return fmt.Errorf("rel: %w", relErr)
		}

		rel = filepath.ToSlash(rel)

		if entry.IsDir() {
			skipped := (strings.HasPrefix(entry.Name(), ".") && rel != ".") || entry.Name() == dirNodeModules ||
				rel == skipDir
			if skipped {
				return filepath.SkipDir
			}

			return nil
		}

		if strings.HasSuffix(rel, ".go") && !strings.HasSuffix(rel, "_test.go") {
			for _, use := range importedUses(t, path, nil, importPath, names...) {
				problems = append(problems, rel+": "+use)
			}
		}

		return nil
	})
	require.NoError(t, err)

	slices.Sort(problems)

	return problems
}

func TestImportedUses_Otel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{
			name: "the global provider",
			src:  "package p\nimport \"go.opentelemetry.io/otel\"\nvar x = otel.GetTracerProvider()",
			want: []string{"otel.GetTracerProvider"},
		},
		{
			name: "a dot import of otel",
			src:  "package p\nimport . \"go.opentelemetry.io/otel\"\nvar x = GetTracerProvider()",
			want: []string{".GetTracerProvider"},
		},
		{
			name: "the global meter provider, the meter and the propagator",
			src: "package p\nimport \"go.opentelemetry.io/otel\"\nvar a = otel.GetMeterProvider()\n" +
				"var b = otel.Meter(\"m\")\nvar c = otel.GetTextMapPropagator()",
			want: []string{"otel.GetMeterProvider", "otel.Meter", "otel.GetTextMapPropagator"},
		},
		{
			name: "a method value and a stored function",
			src: "package p\nimport \"go.opentelemetry.io/otel\"\nvar a = otel.GetMeterProvider\n" +
				"func f() { g := otel.Tracer; _ = g }",
			want: []string{"otel.GetMeterProvider", "otel.Tracer"},
		},
		{
			name: "a renamed import of otel",
			src:  "package p\nimport o \"go.opentelemetry.io/otel\"\nvar a = o.GetTextMapPropagator()",
			want: []string{"o.GetTextMapPropagator"},
		},
		{
			name: "setting it is another call",
			src:  "package p\nimport \"go.opentelemetry.io/otel\"\nfunc f() { otel.SetErrorHandler(nil) }",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, importedUses(t, "p.go", tt.src, otelPath, globalOtelNames()...))
		})
	}
}

func TestImportedUses_OtelSetters(t *testing.T) {
	t.Parallel()

	src := "package p\nimport \"go.opentelemetry.io/otel\"\nfunc f() { otel.SetTracerProvider(nil); " +
		"otel.SetMeterProvider(nil); otel.SetTextMapPropagator(nil); otel.SetLogger(nil) }"

	assert.Equal(t,
		[]string{"otel.SetTracerProvider", "otel.SetMeterProvider", "otel.SetTextMapPropagator"},
		importedUses(t, "p.go", src, otelPath, setterOtelNames()...))
}

func TestImportedUses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{name: "a type", src: "package p\nimport \"sync\"\nvar x sync.Pool", want: []string{"sync.Pool"}},
		{name: "a literal", src: "package p\nimport \"sync\"\nvar x = sync.Pool{}", want: []string{"sync.Pool"}},
		{name: "a renamed import", src: "package p\nimport s \"sync\"\nvar x s.Pool", want: []string{"s.Pool"}},
		{name: "a dot import of sync", src: "package p\nimport . \"sync\"\nvar x Pool", want: []string{".Pool"}},
		{name: "another name", src: "package p\nimport \"sync\"\nvar x sync.Map"},
		{name: "another package", src: "package p\nimport \"y/sync\"\nvar x sync.Pool"},
		{name: "a field of a value", src: "package p\nfunc f(v T) { _ = v.Pool }"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, importedUses(t, "p.go", tt.src, syncPath, "Pool"))
		})
	}
}

// TestSyncPool_Repository fails when non-test code outside pkgs/slogkit uses a [sync.Pool]. A pool keeps what it was
// last given until a collection, so request content (an evaluation context, a member id, a body) must never sit in
// one: such data is plain memory that the garbage collector takes. The log handler is the one exception: its buffer
// holds one bounded log line, is taken and returned inside a single call, and keeps only the last log line, which is
// already in the log. There is no allow-list.
func TestSyncPool_Repository(t *testing.T) {
	t.Parallel()

	for _, problem := range repositoryUses(t, poolDir, syncPath, "Pool") {
		assert.Fail(t, problem+": request data is plain memory, never kept in a sync.Pool (docs/dev/logging.md)")
	}
}

// TestGlobalTracer_Repository fails when non-test code outside pkgs/tracing asks OpenTelemetry for the global tracer
// provider, the global meter provider or the global propagator (otel.GetTracerProvider, otel.Tracer,
// otel.GetMeterProvider, otel.Meter, otel.GetTextMapPropagator). A span is started from the tracing.Providers that the
// wiring injects, so that a test and a second server in one process see their own spans and never the global state.
// The Set calls are other calls, which the telemetry install code needs for third-party instrumentation. There is
// no allow-list.
func TestGlobalTracer_Repository(t *testing.T) {
	t.Parallel()

	for _, problem := range repositoryUses(t, tracingDir, otelPath, globalOtelNames()...) {
		assert.Fail(t, problem+": start spans from the injected tracing.Providers (docs/dev/telemetry.md)")
	}
}

// globalOtelNames are the functions of the otel package that read the process-wide providers and propagator.
func globalOtelNames() []string {
	return []string{"GetTracerProvider", "Tracer", "GetMeterProvider", "Meter", "GetTextMapPropagator"}
}

// setterOtelNames are the functions of the otel package that replace the process-wide providers and propagator.
func setterOtelNames() []string {
	return []string{"SetTracerProvider", "SetMeterProvider", "SetTextMapPropagator"}
}

// TestGlobalOtelSetters_Repository fails when non-test code replaces the process-wide tracer provider, meter provider
// or propagator anywhere but the one place that installs the providers of the relay (OtelService, in
// internal/relay/api/opentelemetry/otel.go): a second caller would silently replace the relay's own. The list is
// exact: a call removed fails it too.
func TestGlobalOtelSetters_Repository(t *testing.T) {
	t.Parallel()

	const installer = "internal/relay/api/opentelemetry/otel.go: "

	want := []string{
		installer + "otel.SetTextMapPropagator", installer + "otel.SetTracerProvider",
		installer + "otel.SetTracerProvider",
	}

	assert.Equal(t, want, repositoryUses(t, "", otelPath, setterOtelNames()...),
		"only OtelService installs the global providers and propagator: give the code the injected tracing.Providers; "+
			"if a call here went away, lower the list")
}

const otelhttpPath = "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

// TestOtelhttp_Repository fails when non-test code outside pkgs/tracing builds an otelhttp transport, handler or
// middleware. The
// client instrumentation records the URL of the request, query included, and the text of its errors in a span: only
// tracing.Providers.Transport hides the secrets of the URL (a signed query, the user info), so every client goes
// through it. There is no allow-list.
func TestOtelhttp_Repository(t *testing.T) {
	t.Parallel()

	constructors := []string{
		"NewTransport", "Transport", "NewHandler", "NewMiddleware", "Get", "Head", "Post", "PostForm",
	}

	for _, problem := range repositoryUses(t, tracingDir, otelhttpPath, constructors...) {
		assert.Fail(t, problem+": build client spans through tracing.Providers.Transport, which hides the secrets of "+
			"the URL (docs/dev/telemetry.md)")
	}
}
