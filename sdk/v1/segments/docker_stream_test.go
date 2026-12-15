//go:build docker

package segments_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// TestDocker_streams: 50,000 members through the streamed calls on a real Valkey, for both layouts.
func TestDocker_streams(t *testing.T) {
	t.Parallel()

	const total = 50_000

	client := valkeyOf(t)

	backend, newErr := valkeystore.New(client)
	require.NoError(t, newErr)

	for _, segment := range []string{segVIP, segCats} {
		t.Run(segment, func(t *testing.T) {
			t.Parallel()

			writer := newWriter(t, backend, segments.WithBatchSize(1000), segments.WithConcurrency(4))

			rep, err := writer.CheckStream(instantCtx(t), segment, list(numbered(0, total)))
			require.NoError(t, err)
			assert.Equal(t, [3]int64{50, total, 0}, [3]int64{rep.Batches, rep.Missing, rep.Unchanged})

			rep, err = writer.SetStream(instantCtx(t), segment, list(numbered(0, total)))
			require.NoError(t, err)

			if segment == segVIP {
				assert.Equal(t, segments.PathSwap, rep.Path)
			} else {
				assert.Equal(t, int64(total), rep.Added)
			}

			rep, err = writer.CheckStream(instantCtx(t), segment, list(numbered(0, total)))
			require.NoError(t, err)
			assert.Equal(t, [2]int64{0, total}, [2]int64{rep.Missing, rep.Unchanged})

			rep, err = writer.RemoveStream(instantCtx(t), segment, list(numbered(0, total)))
			require.NoError(t, err)
			assert.Equal(t, int64(total), rep.Removed)

			rep, err = writer.CheckStream(instantCtx(t), segment, list(numbered(0, total)))
			require.NoError(t, err)
			assert.Equal(t, [2]int64{total, 0}, [2]int64{rep.Missing, rep.Unchanged})
		})
	}
}
