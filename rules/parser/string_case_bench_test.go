package parser_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// BenchmarkStringCase measures the case-insensitive string operations on an attribute with upper-case ASCII.
func BenchmarkStringCase(b *testing.B) {
	input := map[string]any{nameAttr: "Alice-Example-USER"}
	long := map[string]any{nameAttr: "Alice" + strings.Repeat("-Example-USER", 8000)}

	for _, tt := range []struct{ name, rule string }{
		{"eq", `name eq "alice-example-user"`},
		{"ne", `name ne "alice-example-user"`},
		{"sw", `name sw "alice"`},
		{"ew", `name ew "user"`},
		{"co", `name co "example"`},
		{"gt", `name gt "alice"`},
		{"lt", `name lt "alice"`},
		{"ge", `name ge "alice"`},
		{"le", `name le "alice"`},
		{"sw_long", `name sw "alice"`},
	} {
		eval, err := parser.NewEvaluator(tt.rule)
		require.NoError(b, err)

		attrs := input
		if tt.name == "sw_long" {
			attrs = long
		}

		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = eval.Process(attrs)
			}
		})
	}
}
