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

// stuckCount is a store whose count of the members ends only with its context, as a SCAN over a very large database
// that does not finish in time. It keeps what the deadline of the count leaves to the metadata write.
type stuckCount struct {
	*segmentstest.Memory

	countEnd time.Time
	left     time.Duration
}

func (s *stuckCount) Count(ctx context.Context, _ *store.Ref, _ int) (int64, bool, error) {
	s.countEnd, _ = ctx.Deadline()

	<-ctx.Done()

	return 0, false, fmt.Errorf("count: %w", ctx.Err())
}

func (s *stuckCount) WriteMeta(
	ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite,
) (int64, error) {
	writeEnd, _ := ctx.Deadline()
	s.left = writeEnd.Sub(s.countEnd)

	version, err := s.Memory.WriteMeta(ctx, lease, key, meta)
	if err != nil {
		return 0, fmt.Errorf("write metadata: %w", err)
	}

	return version, nil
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
		// short ends a stuck count at once
		short = 20 * time.Millisecond
		// finish is the time of the steps that follow a change
		finish = 10 * time.Second
	)

	flat := &store.Ref{Name: segFlat, Key: flatKey, Layout: store.LayoutSet}

	tests := []struct {
		call        func(ctx context.Context, w *segments.Writer) (*segments.Report, error)
		ref         *store.Ref
		name        string
		meta        string
		wantMembers string
		wantVersion string
		bound       time.Duration
		reserve     time.Duration
		// wantLeft is the least time between the end of the count and the end of the metadata write
		wantLeft time.Duration
	}{
		{
			name:        "add to a set",
			bound:       short,
			wantLeft:    finish - time.Second,
			ref:         flat,
			meta:        flatMeta,
			wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Add(ctx, segFlat, []string{"b"})
			},
		},
		{
			name:        "remove from a set",
			bound:       short,
			wantLeft:    finish - time.Second,
			ref:         flat,
			meta:        flatMeta,
			wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Remove(ctx, segFlat, []string{"a"})
			},
		},
		{
			name:        "bump of a keys segment",
			bound:       short,
			wantLeft:    finish - time.Second,
			ref:         refOf(segCats),
			meta:        catsMeta,
			wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Bump(ctx, segCats)
			},
		},
		{
			// the bound alone would let the count use the whole time: only the reserve leaves the write some
			name: "the reserve ends a long count", bound: time.Hour, reserve: finish - short, wantLeft: finish - short,
			ref:  flat,
			meta: flatMeta, wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Add(ctx, segFlat, []string{"b"})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(tt.ref, "a")

			defs := append(definitions(), segments.Definition{Name: segFlat, Key: flatKey})
			backend := &stuckCount{Memory: mem}
			writer, err := segments.New(backend, defs, segments.WithCountBudget(tt.bound, tt.reserve))
			require.NoError(t, err)

			rep, err := tt.call(instantCtx(t), writer)
			require.NoError(t, err)

			hash := mem.Hash(tt.meta)
			assert.Equal(t, tt.wantVersion, hash[versionID])
			assert.Equal(t, tt.wantMembers, hash["members"])
			assert.Equal(t, int64(1), rep.MetaWritten)
			assert.GreaterOrEqual(t, backend.left, tt.wantLeft)
		})
	}
}
