package parser_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// BenchmarkComplexProcess measures one Process call of a complex query, as a staged rollout writes it, for a context
// that matches and one that does not.
func BenchmarkComplexProcess(b *testing.B) {
	eval, err := parser.NewEvaluator(complexQuery())
	require.NoError(b, err)

	for _, tt := range []struct {
		items map[string]any
		name  string
	}{{name: benchProbeHit, items: complexMatch()}, {name: benchProbeMiss, items: complexMiss()}} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				_, _ = eval.Process(tt.items)
			}
		})
	}
}

// BenchmarkComplexCompile measures NewEvaluator for the same query.
func BenchmarkComplexCompile(b *testing.B) {
	query := complexQuery()

	b.ReportAllocs()

	for range b.N {
		_, err := parser.NewEvaluator(query)
		require.NoError(b, err)
	}
}
