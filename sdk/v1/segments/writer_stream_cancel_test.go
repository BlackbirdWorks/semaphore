package segments_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// lockNeedsLiveContext is a store that cancels the caller's context once members were written, and that refuses a lock
// on a context that has ended, as a real client does.
type lockNeedsLiveContext struct {
	*segmentstest.Memory

	cancel context.CancelFunc
}

func (c lockNeedsLiveContext) Add(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	defer c.cancel()

	n, err := c.Memory.Add(ctx, ref, ids)

	return n, wrapCall("add", err)
}

func (c lockNeedsLiveContext) Remove(ctx context.Context, ref *store.Ref, ids []string) (int64, error) {
	defer c.cancel()

	n, err := c.Memory.Remove(ctx, ref, ids)

	return n, wrapCall("remove", err)
}

func (c lockNeedsLiveContext) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	err := ctx.Err()
	if err != nil {
		return false, fmt.Errorf("live context: %w", err)
	}

	locked, err := c.Memory.Lock(ctx, ref, token, ttl)

	return locked, wrapCall("lock", err)
}

// TestWriter_AddStream_callerCancelAfterWrite: the caller cancels while its batch is written: the final step takes the
// lock on a context of its own, so what was written is announced and the error says only that the call stopped.
func TestWriter_AddStream_callerCancelAfterWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		segment string
		remove  bool
	}{
		{name: "the stream adds", segment: segVIP},
		{name: "the stream removes", segment: segVIP, remove: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.remove {
				mem.Seed(refOf(tt.segment), "a", "b", "c")
			}

			ctx, cancel := context.WithCancel(instantCtx(t))
			defer cancel()

			backend := lockNeedsLiveContext{Memory: mem, cancel: cancel}
			writer := newWriter(t, backend)

			var (
				rep *segments.Report
				err error
			)

			if tt.remove {
				rep, err = writer.RemoveStream(ctx, tt.segment, list([]string{"a", "b"}))
			} else {
				rep, err = writer.AddStream(ctx, tt.segment, list([]string{"a", "b"}))
			}

			require.ErrorIs(t, err, segments.ErrPartial)
			require.ErrorIs(t, err, context.Canceled)
			require.NotErrorIs(t, err, segments.ErrNotAnnounced)
			assert.NotEmpty(t, rep.Announced)
			assert.Equal(t, 1, announces(mem))
			assert.False(t, mem.Held(refOf(tt.segment)))
		})
	}
}
