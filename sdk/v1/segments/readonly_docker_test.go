//go:build docker

package segments_test

import (
	"context"
	"fmt"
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

	require.NoError(t, client.Do(instantCtx(t), client.B().Replicaof().Host("127.0.0.1").Port(1).Build()).Error())

	size := func() int64 {
		n, sizeErr := client.Do(instantCtx(t), client.B().Dbsize().Build()).AsInt64()
		require.NoError(t, sizeErr)

		return n
	}
	before := size()

	calls := map[string]func(ctx context.Context, name string) error{
		layoutSet: func(ctx context.Context, name string) error {
			_, callErr := writer.Set(ctx, name, []string{"a", "b"})
			if callErr != nil {
				return fmt.Errorf("set: %w", callErr)
			}

			return nil
		},
		"add": func(ctx context.Context, name string) error {
			_, callErr := writer.Add(ctx, name, []string{"a"})
			if callErr != nil {
				return fmt.Errorf("add: %w", callErr)
			}

			return nil
		},
		"remove": func(ctx context.Context, name string) error {
			_, callErr := writer.Remove(ctx, name, []string{"a"})
			if callErr != nil {
				return fmt.Errorf("remove: %w", callErr)
			}

			return nil
		},
		"bump": func(ctx context.Context, name string) error {
			_, callErr := writer.Bump(ctx, name)
			if callErr != nil {
				return fmt.Errorf("bump: %w", callErr)
			}

			return nil
		},
	}

	for _, name := range []string{segVIP, segPlain, segCats} {
		for verb, call := range calls {
			callErr := call(instantCtx(t), name)
			require.ErrorIs(t, callErr, segments.ErrReadOnly, "%s %s", verb, name)
			require.ErrorIs(t, callErr, segments.ErrStore, "%s %s", verb, name)
		}
	}

	assert.Equal(t, before, size(), "nothing was written")
}
