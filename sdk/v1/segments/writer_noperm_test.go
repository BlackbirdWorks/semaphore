package segments_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// errNoPerm is what a server with an ACL answers to a command that its user may not run.
var errNoPerm = errors.New("NOPERM this user has no permissions to run the 'hset' command")

// deniedMeta is a store whose metadata write is refused by the ACL, and counts the tries.
type deniedMeta struct {
	store.Store

	writes int
}

func (d *deniedMeta) WriteMeta(context.Context, *store.Lease, string, *store.MetaWrite) (int64, error) {
	d.writes++

	return 0, fmt.Errorf("write meta: %w", segmentadmin.StoreErr("EVAL", errNoPerm))
}

// TestWriter_noPermission: an ACL refusal has its own class and is not tried again: one write of the metadata.
func TestWriter_noPermission(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call       func(w *segments.Writer) error
		name       string
		wantWrites int
	}{
		{name: "adds", wantWrites: 1, call: func(w *segments.Writer) error {
			_, err := w.Add(instantCtx(t), segVIP, []string{"a"})

			return wrapCall("add", err)
		}},
		{name: "sets", wantWrites: 1, call: func(w *segments.Writer) error {
			_, err := w.Set(instantCtx(t), segVIP, []string{"a"})

			return wrapCall("set", err)
		}},
		{name: "bumps", wantWrites: 1, call: func(w *segments.Writer) error {
			_, err := w.Bump(instantCtx(t), segVIP)

			return wrapCall("bump", err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := &deniedMeta{Store: segmentstest.NewMemory()}

			err := tt.call(newWriter(t, backend))

			require.ErrorIs(t, err, segments.ErrNoPermission)
			require.ErrorIs(t, err, segments.ErrStore)
			require.NotErrorIs(t, err, segments.ErrReadOnly)
			require.ErrorContains(t, err, "'hset' command")
			assert.Equal(t, tt.wantWrites, backend.writes)
		})
	}
}
