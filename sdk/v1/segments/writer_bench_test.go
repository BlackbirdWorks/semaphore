//go:build bench

package segments_test

import (
	"iter"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// BenchmarkWriter_SetFrom is one replacement of a lookup set of 50,000 members by a stream of 50,000 ids (half of
// them new), against the in-memory store: the per-record cost of the read phase. It reports; it asserts nothing.
func BenchmarkWriter_SetFrom(b *testing.B) {
	const members = 50_000

	seed := make([]string, members)
	input := make([]string, members)

	for i := range members {
		seed[i] = "old-" + strconv.Itoa(i)
		input[i] = "old-" + strconv.Itoa(i+members/2)
	}

	ids := func(yield func(string, error) bool) {
		for _, id := range input {
			if !yield(id, nil) {
				return
			}
		}
	}

	var src iter.Seq2[string, error] = ids

	b.ReportAllocs()

	for b.Loop() {
		b.StopTimer()

		mem := segmentstest.NewMemory()
		mem.Seed(refOf(segPlain), seed...)

		writer, err := segments.New(mem, definitions())
		require.NoError(b, err)

		b.StartTimer()

		_, err = writer.SetFrom(segmentstest.WithInstantWaits(b.Context()), segPlain, src)
		require.NoError(b, err)
	}
}
