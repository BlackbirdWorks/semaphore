package segments_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// recordingStore keeps the ids that the writer hands to Replace, then forwards them.
type recordingStore struct {
	*segmentstest.Memory

	sent []string
}

func (r *recordingStore) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	for id := range rep.IDs {
		r.sent = append(r.sent, id)
	}

	forwarded := *rep
	forwarded.IDs = slices.Values(slices.Clone(r.sent))

	changed, err := r.Memory.Replace(ctx, ref, &forwarded)
	if err != nil {
		return changed, fmt.Errorf("replace: %w", err)
	}

	return changed, nil
}

// TestWriter_SetStream_wireIDs: a swap sends each id of the list once, whatever the batch repeats, and ends with the
// same members and the same report as before.
func TestWriter_SetStream_wireIDs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		input       []string
		wantMembers []string
		wantSent    []string
		want        [4]int64 // Added, Unchanged, Duplicates, Accepted
		batch       int
	}{
		{
			name: "one id", input: []string{"a"}, batch: 4, wantMembers: []string{"a"}, wantSent: []string{"a"},
			want: [4]int64{1, 0, 0, 1},
		},
		{
			name: "no repeat", input: []string{"c", "a", "b"}, batch: 4, wantMembers: []string{"a", "b", "c"},
			wantSent: []string{"c", "a", "b"}, want: [4]int64{3, 0, 0, 3},
		},
		{
			name: "repeat in a batch", input: []string{"a", "a", "b", "c", "c", "c"}, batch: 6,
			wantMembers: []string{"a", "b", "c"}, wantSent: []string{"a", "b", "c"},
			want: [4]int64{3, 0, 3, 6},
		},
		{
			name: "repeat in two batches stays", input: []string{"a", "b", "a", "b"}, batch: 2,
			wantMembers: []string{"a", "b"}, wantSent: []string{"a", "b", "a", "b"},
			want: [4]int64{4, 0, 0, 4},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := &recordingStore{Memory: segmentstest.NewMemory()}

			rep, err := newWriter(t, backend, segments.WithBatchSize(tt.batch)).SetStream(
				instantCtx(t), segVIP, list(tt.input))
			require.NoError(t, err)
			assert.Equal(t, tt.want, [4]int64{rep.Added, rep.Unchanged, rep.Duplicates, rep.Accepted})
			assert.Equal(t, tt.wantMembers, backend.Members(refOf(segVIP)))

			assert.Equal(t, tt.wantSent, backend.sent, "the ids on the wire, in the order they came first")
		})
	}
}
