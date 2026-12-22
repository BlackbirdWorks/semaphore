package segments_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var errReplaceBoom = errors.New("replace boom")

type streamReplaceStore struct {
	*segmentstest.Memory

	replaceErr error
}

func (s streamReplaceStore) Replace(
	context.Context, *store.Ref, *store.Replacement,
) (int64, error) {
	return 0, s.replaceErr
}

func TestWriter_SetStream_PreservesInheritedPendingAndLockLost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		replaceErr  error
		wantErr     error
		name        string
		seedPending string
		wantPending bool
	}{
		{
			name:        "inherited pending mark kept on replace error",
			seedPending: "prior-pending-token",
			replaceErr:  errReplaceBoom,
			wantErr:     errReplaceBoom,
			wantPending: true,
		},
		{
			name:        "lock loss from replace returns ErrLockLost",
			replaceErr:  store.ErrLockNotHeld,
			wantErr:     segments.ErrLockLost,
			wantPending: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segVIP), "a")

			metaKey := metaKeyOf(segVIP)
			if tt.seedPending != "" {
				mem.Mark(metaKey, tt.seedPending)
			}

			writer := newWriter(t, streamReplaceStore{Memory: mem, replaceErr: tt.replaceErr})

			_, err := writer.SetStream(instantCtx(t), segVIP, list([]string{"b"}))
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantPending, mem.Hash(metaKey)["pending"] != "")
		})
	}
}
