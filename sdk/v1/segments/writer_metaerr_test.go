package segments_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// errServer is what a server answers to a command on a key of another type.
var errServer = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// brokenMeta is a store whose metadata read fails with the given error, as a server does for a key of another type.
type brokenMeta struct {
	store.Store

	err error
}

func (b *brokenMeta) Meta(context.Context, string) (store.Meta, bool, error) {
	return store.Meta{}, false, b.err
}

// TestWriter_metaReadFailures: a read of the metadata that fails has its own sentinel, which is not "members changed,
// signal not written"; a key of another type is a typed error that names the key and is not repaired by a repeat. In
// both cases the call writes nothing: not a member, not the version key, not the metadata.
func TestWriter_metaReadFailures(t *testing.T) {
	t.Parallel()

	wrongType := fmt.Errorf("%w: EVAL: %w", segmentadmin.ErrWrongType, errServer)

	tests := []struct {
		call      func(w *segments.Writer) error
		wantIs    error
		wantNot   error
		name      string
		readErr   error
		wantInMsg string
	}{
		{
			name: "bump with a read that fails", readErr: errServer, wantIs: segments.ErrMetaUnreadable,
			wantNot: segments.ErrMetaNotWritten,
			call: func(w *segments.Writer) error {
				_, err := w.Bump(context.Background(), segVIP)

				return fmt.Errorf("%w", err)
			},
		},
		{
			name: "add with a read that fails", readErr: errServer, wantIs: segments.ErrMetaUnreadable,
			wantNot: segments.ErrMetaNotWritten,
			call: func(w *segments.Writer) error {
				_, err := w.Add(context.Background(), segVIP, []string{"a"})

				return fmt.Errorf("%w", err)
			},
		},
		{
			name: "set with a read that fails", readErr: errServer, wantIs: segments.ErrMetaUnreadable,
			wantNot: segments.ErrMetaNotWritten,
			call: func(w *segments.Writer) error {
				_, err := w.Set(context.Background(), segVIP, []string{"a"})

				return fmt.Errorf("%w", err)
			},
		},
		{
			name: "bump on a key of another type", readErr: wrongType, wantIs: segments.ErrMetaKeyType,
			wantNot: segments.ErrMetaNotWritten, wantInMsg: vipMeta,
			call: func(w *segments.Writer) error {
				_, err := w.Bump(context.Background(), segVIP)

				return fmt.Errorf("%w", err)
			},
		},
		{
			name: "add on a key of another type", readErr: wrongType, wantIs: segments.ErrMetaKeyType,
			wantNot: segments.ErrMetaUnreadable, wantInMsg: "remove the key by hand",
			call: func(w *segments.Writer) error {
				_, err := w.Add(context.Background(), segVIP, []string{"a"})

				return fmt.Errorf("%w", err)
			},
		},
		{
			name: "stat on a key of another type", readErr: wrongType, wantIs: segments.ErrMetaKeyType,
			wantNot: segments.ErrMetaNotWritten, wantInMsg: vipMeta,
			call: func(w *segments.Writer) error {
				_, err := w.Stat(context.Background(), segVIP)

				return fmt.Errorf("%w", err)
			},
		},
		{
			name: "stat with a read that fails", readErr: errServer, wantNot: segments.ErrMetaKeyType,
			call: func(w *segments.Writer) error {
				_, err := w.Stat(context.Background(), segVIP)

				return fmt.Errorf("%w", err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			writer, err := segments.New(&brokenMeta{Store: mem, err: tt.readErr}, definitions(),
				segments.WithWait(instant))
			require.NoError(t, err)

			err = tt.call(writer)
			require.Error(t, err)

			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}

			require.NotErrorIs(t, err, tt.wantNot)
			assert.Contains(t, err.Error(), tt.wantInMsg)
			assert.NotContains(t, err.Error(), "read the metadata: read the metadata")
			assert.Empty(t, mem.Members(refOf(segVIP)), "no member is written")
			assert.Zero(t, countCalls(mem, 0, announceVIP), "the version key is not written")
			assert.Zero(t, countCalls(mem, 0, metaVIP), "the metadata is not written")
		})
	}
}

// TestWriter_Set_observedVersion: a call that writes nothing reports the version of the metadata that it looked at,
// read under its lock; a segment without a record reports zero; a dry run holds no lock and observes nothing.
func TestWriter_Set_observedVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		seed         []string
		opts         []segments.CallOption
		recorded     int
		wantObserved int64
	}{
		{name: "a record of version 3", seed: []string{"a"}, recorded: 3, wantObserved: 3},
		{name: "no record", seed: []string{"a"}},
		{name: "a dry run", seed: []string{"a"}, recorded: 2, opts: []segments.CallOption{segments.WithDryRun()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segVIP), tt.seed...)

			for range tt.recorded {
				_, err := mem.WriteMeta(t.Context(), vipMeta, &store.MetaWrite{
					UpdatedAt: clock.Now().
						UTC(),
					Layout:     store.LayoutSet,
					Mode:       modeSnapshot,
					Members:    1,
					HasMembers: true,
				})
				require.NoError(t, err)
			}

			rep, err := newWriter(t, mem).Set(t.Context(), segVIP, tt.seed, tt.opts...)
			require.NoError(t, err)
			assert.Equal(t, tt.wantObserved, rep.ObservedVersion)
		})
	}
}
