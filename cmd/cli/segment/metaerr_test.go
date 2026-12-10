package segment_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// wrongTypeMeta is a store whose metadata read is refused as a server does for a key of another type.
type wrongTypeMeta struct {
	store.Store
}

func (wrongTypeMeta) Meta(context.Context, string) (store.Meta, bool, error) {
	return store.Meta{}, false, fmt.Errorf("read the metadata: %w: EVAL: WRONGTYPE", segmentadmin.ErrWrongType)
}

// TestRun_bumpMetaReadFailures: a read of the metadata that fails is not "the members may be changed" (a bump writes
// nothing after it): it exits with the code of a store failure and says that nothing was written. A key of another
// type is its own failure, with its own text and the default exit code of a failure, and names what to do by hand.
func TestRun_bumpMetaReadFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wrap     func(mem *segmentstest.Memory) store.Store
		want     []string
		wantNot  []string
		wantCode int
	}{
		{
			name: "a read that fails",
			wrap: func(mem *segmentstest.Memory) store.Store {
				mem.FailFrom("META", 1)

				return mem
			},
			wantCode: helper.ExitTransport,
			want: []string{
				"state: the metadata record of the segment could not be read: this call wrote nothing after the failed read",
				"next: run the same command again",
			},
			wantNot: []string{"members may be changed"},
		},
		{
			name:     "a key of another type",
			wrap:     func(mem *segmentstest.Memory) store.Store { return wrongTypeMeta{Store: mem} },
			wantCode: helper.ExitFailure,
			want: []string{
				"semaphore:segment:{vip}:meta",
				"state: the metadata key of the segment holds a value that is not a hash: nothing was written",
				"next: check what the key holds, remove it by hand (DEL), then run: semaphore-cli segment bump",
			},
			wantNot: []string{"members may be changed", "run the same command again"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			backend := &segment.Backend{Admin: admintest.New(), Segments: tt.wrap(mem)}

			var out, errOut bytes.Buffer

			err := runWith(t.Context(), connectTo(backend), strings.NewReader(""), files(),
				&helper.Streams{Stdout: &out, Stderr: &errOut}, cmdArgs(cmdBump, segVIP))
			require.Error(t, err)
			assert.Equal(t, tt.wantCode, helper.ExitCodeOf(err))

			for _, text := range tt.want {
				assert.Contains(t, err.Error(), text)
			}

			for _, text := range tt.wantNot {
				assert.NotContains(t, err.Error(), text)
			}

			require.NotErrorIs(t, err, segments.ErrMetaNotWritten)
			assert.Zero(t, countOf(mem.Calls(), "ANNOUNCE"), "no version key is written")
			assert.Zero(t, countOf(mem.Calls(), "WRITEMETA"), "no metadata is written")
		})
	}
}
