//go:build docker

package segments_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// TestDocker_diffOnAReplica: a diff only reads, so it works against a real read-only replica for each layout and mode,
// shows the same change as against the primary, and leaves the server as it was (DBSIZE); applying it is ErrReadOnly.
func TestDocker_diffOnAReplica(t *testing.T) {
	t.Parallel()

	client := valkeyOf(t)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, definitions())
	require.NoError(t, err)

	names := []string{segVIP, segPlain, segCats}

	for _, name := range names {
		_, err = writer.Set(instantCtx(t), name, []string{"a", "b", "c"})
		require.NoError(t, err)
	}

	want := map[string][]string{}

	for _, name := range names {
		var primary *segments.Diff

		primary, err = writer.Diff(instantCtx(t), name, []string{"b", "c", "d"})
		require.NoError(t, err)

		want[name] = slices.Concat(slices.Collect(primary.Adds()), []string{"|"}, slices.Collect(primary.Removes()))
	}

	require.NoError(t, client.Do(instantCtx(t), client.B().Replicaof().Host("127.0.0.1").Port(1).Build()).Error())

	size, err := client.Do(instantCtx(t), client.B().Dbsize().Build()).AsInt64()
	require.NoError(t, err)

	for _, name := range names {
		diff, diffErr := writer.Diff(instantCtx(t), name, []string{"b", "c", "d"})
		require.NoError(t, diffErr, name)
		assert.Equal(
			t,
			want[name],
			slices.Concat(slices.Collect(diff.Adds()), []string{"|"}, slices.Collect(diff.Removes())),
		)

		_, applyErr := diff.Apply(instantCtx(t))
		require.ErrorIs(t, applyErr, segments.ErrReadOnly, name)
	}

	after, err := client.Do(instantCtx(t), client.B().Dbsize().Build()).AsInt64()
	require.NoError(t, err)
	assert.Equal(t, size, after, "nothing was written")
}
