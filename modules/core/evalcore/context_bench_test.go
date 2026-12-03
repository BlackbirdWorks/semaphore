//go:build bench

package evalcore_test

import (
	"strconv"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
)

// BenchmarkConvertEvaluationCtxFromRequest is the conversion of the decoded context of a request.
func BenchmarkConvertEvaluationCtxFromRequest(b *testing.B) {
	for _, attrs := range []int{5, 21} {
		custom := map[string]any{targetingKeyEntry: "user-1", "age": float64(41), "ratio": 1.5}
		for i := range attrs - 3 {
			custom["a"+strconv.Itoa(i)] = "v" + strconv.Itoa(i)
		}

		b.Run("attrs="+strconv.Itoa(attrs), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_ = evalcore.ConvertEvaluationCtxFromRequest("user-1", custom)
			}
		})
	}
}
