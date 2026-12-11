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
	return store.Meta{}, false, fmt.Errorf(
		"read the metadata: %w: EVAL: %w: WRONGTYPE",
		segmentadmin.ErrStore,
		segmentadmin.ErrWrongType,
	)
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

// wrongTypeAll is a store whose metadata commands (read and mark) are refused as a real server refuses them for a key
// of another type: the error wraps the store root and the wrong type, as the real stores wrap it.
type wrongTypeAll struct {
	wrongTypeMeta
}

func (wrongTypeAll) SetPending(context.Context, *store.Lease, string, string) (string, error) {
	return "", fmt.Errorf("set pending: %w: EVAL: %w: WRONGTYPE", segmentadmin.ErrStore, segmentadmin.ErrWrongType)
}

// TestRun_metaKeyWrongType: a metadata key that holds a string is the exit code of a failure (1), as documented, for
// every command that reaches it, with the hint to remove the key by hand: a store error that wraps ErrStore does not
// make it a transport failure (4), which a retry loop would repeat for ever.
func TestRun_metaKeyWrongType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "bump", args: cmdArgs(cmdBump, segVIP)},
		{name: "add", args: cmdArgs(cmdAdd, segVIP, "a")},
		{name: "stat", args: cmdArgs(cmdStat, segVIP)},
		{name: "import with the diff", args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)},
		{name: "import by the swap, the mark", args: cmdArgs(cmdImport, segVIP, flagFrom, "-")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := &segment.Backend{
				Admin:    admintest.New(),
				Segments: wrongTypeAll{wrongTypeMeta{Store: segmentstest.NewMemory()}},
			}

			var out, errOut bytes.Buffer

			err := runWith(t.Context(), connectTo(backend), strings.NewReader("a\n"), files(),
				&helper.Streams{Stdout: &out, Stderr: &errOut}, tt.args)
			require.ErrorIs(t, err, segments.ErrMetaKeyType)
			assert.Equal(t, helper.ExitFailure, helper.ExitCodeOf(err))
			assert.Contains(t, err.Error(), "remove it by hand")
		})
	}
}
