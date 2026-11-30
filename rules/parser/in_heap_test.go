package parser_test

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// retainedHeapKiB reports the heap (KiB) kept by an evaluator after one Process
// call and three GCs, and the evaluator itself. It reads process-wide memory
// statistics, so it is only meaningful in a benchmark, which runs alone.
func retainedHeapKiB(tb testing.TB, rule string) (float64, *parser.Evaluator) {
	tb.Helper()
	runtime.GC()

	var memBefore, memAfter runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	eval, err := parser.NewEvaluator(rule)
	require.NoError(tb, err)
	_, err = eval.Process(map[string]any{})
	require.NoError(tb, err)

	for range 3 {
		runtime.GC()
	}

	runtime.ReadMemStats(&memAfter)

	return float64(int64(memAfter.HeapAlloc)-int64(memBefore.HeapAlloc)) / 1024, eval
}

// BenchmarkInSetHeap reports the heap a compiled list keeps after NewEvaluator, one
// Process call and three GCs. The figure includes the rule text if the
// evaluator retains it.
func BenchmarkInSetHeap(b *testing.B) {
	benches := []struct {
		name string
		rule string
	}{
		{name: "str1k", rule: sIn + seqStrs(1000)},
		{name: "int1k", rule: nIn + seqInts(1000)},
		{name: "str300k", rule: sIn + seqStrs(300000)},
		{name: "int300k", rule: nIn + seqInts(300000)},
	}
	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			var (
				kib  float64
				eval *parser.Evaluator
			)
			for range b.N {
				kib, eval = retainedHeapKiB(b, bench.rule)
			}

			b.ReportMetric(kib, "retained-KiB")
			b.ReportMetric(float64(len(bench.rule))/1024, "rule-text-KiB")
			runtime.KeepAlive(eval)
		})
	}
}
