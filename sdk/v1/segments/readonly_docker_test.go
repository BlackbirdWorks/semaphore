//go:build docker

package segments_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// TestDocker_readOnlyEndpoint: every call that writes returns ErrReadOnly (and ErrStore) against a replica, for each
// layout and mode, and the server holds exactly what it held before.
func TestDocker_readOnlyEndpoint(t *testing.T) {
	t.Parallel()

	client := valkeyOf(t)

	backend, err := valkeystore.New(client)
	require.NoError(t, err)

	writer, err := segments.New(backend, definitions())
	require.NoError(t, err)

	require.NoError(t, client.Do(t.Context(), client.B().Replicaof().Host("127.0.0.1").Port(1).Build()).Error())

	size := func() int64 {
		n, sizeErr := client.Do(t.Context(), client.B().Dbsize().Build()).AsInt64()
		require.NoError(t, sizeErr)

		return n
	}
	before := size()

	calls := map[string]func(ctx context.Context, name string) error{
		"set": func(ctx context.Context, name string) error {
			_, callErr := writer.Set(ctx, name, []string{"a", "b"})

			return callErr
		},
		"add": func(ctx context.Context, name string) error {
			_, callErr := writer.Add(ctx, name, []string{"a"})

			return callErr
		},
		"remove": func(ctx context.Context, name string) error {
			_, callErr := writer.Remove(ctx, name, []string{"a"})

			return callErr
		},
		"bump": func(ctx context.Context, name string) error {
			_, callErr := writer.Bump(ctx, name)

			return callErr
		},
	}

	for _, name := range []string{segVIP, segPlain, segCats} {
		for verb, call := range calls {
			err := call(t.Context(), name)
			require.ErrorIs(t, err, segments.ErrReadOnly, "%s %s", verb, name)
			assert.ErrorIs(t, err, segments.ErrStore, "%s %s", verb, name)
		}
	}

	assert.Equal(t, before, size(), "nothing was written")
}
