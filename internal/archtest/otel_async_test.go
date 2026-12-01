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

const sdkTracePath = "go.opentelemetry.io/otel/sdk/trace"

// synchronousExport are the functions of the OpenTelemetry trace SDK that make the export synchronous or blocking: a
// request would wait for the collector. The relay exports spans only through the batch span processor, which drops a
// span when its queue is full.
func synchronousExport() []string {
	return []string{"WithSyncer", "NewSimpleSpanProcessor", "WithBlocking"}
}

// synchronousExportIn lists the references of the file to the functions of synchronousExport, as position and name.
func synchronousExportIn(fset *token.FileSet, file *ast.File) []string {
	names := map[string]bool{}

	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || path != sdkTracePath {
			continue
		}

		name := "trace"
		if spec.Name != nil {
			name = spec.Name.Name
		}

		names[name] = true
	}

	var found []string

	ast.Inspect(file, func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}

		base, ok := selector.X.(*ast.Ident)
		if ok && names[base.Name] && slices.Contains(synchronousExport(), selector.Sel.Name) {
			found = append(found, fset.Position(selector.Pos()).String()+" "+base.Name+"."+selector.Sel.Name)
		}

		return true
	})

	return found
}

func TestSynchronousExportIn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		source    string
		wantCount int
	}{
		{
			name: "batcher only",
			source: `package p
import sdktrace "go.opentelemetry.io/otel/sdk/trace"
var _ = sdktrace.WithBatcher`,
		},
		{
			name: "syncer",
			source: `package p
import sdktrace "go.opentelemetry.io/otel/sdk/trace"
var _ = sdktrace.WithSyncer`,
			wantCount: 1,
		},
		{
			name: "simple processor and blocking, without an alias",
			source: `package p
import "go.opentelemetry.io/otel/sdk/trace"
var _ = trace.NewSimpleSpanProcessor
var _ = trace.WithBlocking`,
			wantCount: 2,
		},
		{
			name: "the same name of another package",
			source: `package p
import "example.com/other"
var _ = other.WithSyncer`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, "x.go", tt.source, parser.SkipObjectResolution)
			require.NoError(t, err)

			assert.Len(t, synchronousExportIn(fset, file), tt.wantCount)
		})
	}
}

// TestNoSynchronousSpanExport_Repository fails when non-test code references sdktrace.WithSyncer,
// sdktrace.NewSimpleSpanProcessor or sdktrace.WithBlocking: OpenTelemetry exports only through the asynchronous batch
// processor, so a slow or dead collector costs dropped telemetry, never request latency. There is no allow-list.
func TestNoSynchronousSpanExport_Repository(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()

	err := filepath.WalkDir("../..", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if entry.IsDir() {
			switch entry.Name() {
			case ".git", "node_modules", "vendor", "docs", ".github":
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		file, parseErr := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if parseErr != nil {
			return fmt.Errorf("parse %s: %w", path, parseErr)
		}

		for _, found := range synchronousExportIn(fset, file) {
			assert.Fail(t, "synchronous or blocking span export: "+found)
		}

		return nil
	})
	require.NoError(t, err)
}
