//go:build docker

package segments_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// TestDocker_setStream: a streamed Set of 50,000 members on a real Valkey, for both layouts, in batches that run at once.
func TestDocker_setStream(t *testing.T) {
	t.Parallel()

	const total = 50_000

	client := valkeyOf(t)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	for _, segment := range []string{segVIP, segCats} {
		t.Run(segment, func(t *testing.T) {
			t.Parallel()

			writer := newWriter(t, backend, segments.WithBatchSize(1000), segments.WithConcurrency(4))

			rep, err := writer.SetStream(instantCtx(t), segment, list(numbered(0, total)))
			require.NoError(t, err)
			assert.Equal(t, counts{Added: total}, countsOf(rep))

			// 10,000 new, 20,000 gone, 30,000 kept: the dry run says it, then the call does it
			input := numbered(20_000, 60_000)

			dry, err := writer.SetStream(instantCtx(t), segment, list(input), segments.WithDryRun())
			require.NoError(t, err)

			rep, err = writer.SetStream(instantCtx(t), segment, list(input))
			require.NoError(t, err)

			want := counts{Added: 10_000, Removed: 20_000, Unchanged: 30_000}
			assert.Equal(t, want, countsOf(dry))
			assert.Equal(t, want, countsOf(rep))

			stat, err := writer.Stat(instantCtx(t), segment)
			require.NoError(t, err)
			assert.GreaterOrEqual(t, stat.Count, int64(1))
			if !stat.AtLeast {
				assert.Equal(t, int64(40_000), stat.Count)
			}

			again, err := writer.SetStream(instantCtx(t), segment, list(input))
			require.NoError(t, err)
			assert.Equal(t, counts{Unchanged: 40_000}, countsOf(again))
			assert.Empty(t, again.Announced)
		})
	}
}
