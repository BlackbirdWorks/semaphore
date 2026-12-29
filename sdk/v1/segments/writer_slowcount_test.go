package segments_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// stuckCount is a store whose count of the members ends only with its context, as a SCAN over a very large database
// that does not finish in time.
type stuckCount struct{ *segmentstest.Memory }

func (stuckCount) Count(ctx context.Context, _ *store.Ref, _ int) (int64, bool, error) {
	<-ctx.Done()

	return 0, false, fmt.Errorf("count: %w", ctx.Err())
}

// TestWriter_slowCount pins that a count of the members that does not finish leaves the metadata write its time: the
// metadata is written without a count and the call succeeds.
func TestWriter_slowCount(t *testing.T) {
	t.Parallel()

	const (
		// a set whose key is outside the slot of its metadata key is counted by a command before the write
		segFlat  = "flat"
		flatKey  = "audiences:flat"
		flatMeta = "semaphore:segment:{flat}:meta"
	)

	flat := &store.Ref{Name: segFlat, Key: flatKey, Layout: store.LayoutSet}

	tests := []struct {
		call        func(ctx context.Context, w *segments.Writer) (*segments.Report, error)
		ref         *store.Ref
		name        string
		meta        string
		wantMembers string
		wantVersion string
	}{
		{
			name: "add to a set", ref: flat, meta: flatMeta, wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Add(ctx, segFlat, []string{"b"})
			},
		},
		{
			name: "remove from a set", ref: flat, meta: flatMeta, wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Remove(ctx, segFlat, []string{"a"})
			},
		},
		{
			name: "bump of a keys segment", ref: refOf(segCats), meta: catsMeta, wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Bump(ctx, segCats)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(tt.ref, "a")

			defs := append(definitions(), segments.Definition{Name: segFlat, Key: flatKey})
			writer, err := segments.New(stuckCount{Memory: mem}, defs)
			require.NoError(t, err)

			rep, err := tt.call(instantCtx(t), writer)
			require.NoError(t, err)

			hash := mem.Hash(tt.meta)
			assert.Equal(t, tt.wantVersion, hash[versionID])
			assert.Equal(t, tt.wantMembers, hash["members"])
			assert.Equal(t, int64(1), rep.MetaWritten)
		})
	}
}
