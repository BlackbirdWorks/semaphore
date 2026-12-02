package archtest_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/archtest"
)

// anyPrelude declares a port of the module, a concrete type and a named empty interface.
const anyPrelude = `package fixture

import (
	"context"
	"errors"
	"io"
	"net/http"
)

type Provider interface{ Contains() bool }

type Source interface{ Members() []string }

type node any

type impl struct{}

var errX = errors.New("x")

var _ = context.Background
var _ = io.EOF
var _ = http.StatusOK
var _ = errX
`

// TestCheckAssertions_Any pins the rule for a value of type any: an assertion or a type switch case to an interface of
// the module is capability discovery and is found (the old shape of segment.SupportsMode); the shapes that are not are
// not.
func TestCheckAssertions_Any(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		wantFuncs []string
	}{
		{
			name:      "an assertion of any to a port is found (the old shape of source.go)",
			body:      "func supports(store any) bool {\n\t_, ok := store.(Provider)\n\treturn ok\n}\n",
			wantFuncs: []string{"supports"},
		},
		{
			name: "a type switch case of any to a port is found",
			body: "func kind(store any) int {\n\tswitch store.(type) {\n\tcase Source:\n\t\treturn 1\n\t}\n" +
				"\treturn 0\n}\n",
			wantFuncs: []string{"kind"},
		},
		{
			name:      "a conversion of a value to any does not hide it",
			body:      "func conv(p *impl) bool {\n\t_, ok := any(p).(Provider)\n\treturn ok\n}\n",
			wantFuncs: []string{"conv"},
		},
		{
			name: "a type switch over decoded values with concrete cases is not found",
			body: "func decoded(v any) int {\n\tswitch v.(type) {\n\tcase map[string]any:\n\t\treturn 1\n" +
				"\tcase []any, string:\n\t\treturn 2\n\t}\n\treturn 0\n}\n",
		},
		{
			name: "a standard library interface on a response writer is not found",
			body: "func flush(w http.ResponseWriter) {\n\tif f, ok := w.(http.Flusher); ok {\n\t\tf.Flush()\n\t}\n}\n",
		},
		{
			name: "a standard library interface on any is not found",
			body: "func closer(v any) bool {\n\t_, ok := v.(io.Closer)\n\treturn ok\n}\n",
		},
		{
			name: "errors.As with a port as its target is not an assertion",
			body: "func as(err error) bool {\n\tvar p Provider\n\treturn errors.As(err, &p)\n}\n",
		},
		{
			name: "the result of context.Value is not found",
			body: "type key struct{}\n\nfunc fromContext(ctx context.Context) (Provider, bool) {\n" +
				"\tp, ok := ctx.Value(key{}).(Provider)\n\treturn p, ok\n}\n",
		},
		{
			name: "the result of context.Value kept in a local is not found",
			body: "type key struct{}\n\nfunc fromLocal(ctx context.Context) bool {\n\tv := ctx.Value(key{})\n" +
				"\t_, ok := v.(Provider)\n\treturn ok\n}\n",
		},
		{
			name: "a context.Value local assigned again is found",
			body: "type key struct{}\n\nfunc reassigned(ctx context.Context, other any) bool {\n\tv := ctx.Value(key{})\n" +
				"\tv = other\n\t_, ok := v.(Provider)\n\treturn ok\n}\n",
			wantFuncs: []string{"reassigned"},
		},
		{
			name: "a context.Value local assigned again in a closure is found",
			body: "type key struct{}\n\nfunc inClosure(ctx context.Context, other any) bool {\n\tv := ctx.Value(key{})\n" +
				"\tfn := func() { v = other }\n\tfn()\n\t_, ok := v.(Provider)\n\treturn ok\n}\n",
			wantFuncs: []string{"inClosure"},
		},
		{
			name: "a concrete type on any is not found",
			body: "func concrete(v any) bool {\n\t_, ok := v.(*impl)\n\treturn ok\n}\n",
		},
		{
			name: "a named empty interface as the target is not found",
			body: "func named(v any) bool {\n\t_, ok := v.(node)\n\treturn ok\n}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := writeModule(t, map[string]string{"any.go": anyPrelude + "\n" + tt.body})

			findings, err := archtest.CheckAssertions(t.Context(), dir, []archtest.Build{{}}, nil)
			require.NoError(t, err)

			var got []string

			for _, f := range findings {
				got = append(got, f.Func)
				assert.Contains(t, f.Message, "any is asserted to fixture.")
			}

			assert.Equal(t, tt.wantFuncs, got)
		})
	}
}
