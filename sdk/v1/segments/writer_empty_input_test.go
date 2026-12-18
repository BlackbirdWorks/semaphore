package segments_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	lockPlain   = "LOCK plain"
	unlockPlain = "UNLOCK plain"
)

// TestWriter_emptyInput_storeCalls: a writer that holds the lock and has nothing to write reads and marks, and never
// sends a data write (APPLY): the calls of the store are the proof, for both layouts.
func TestWriter_emptyInput_storeCalls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call      func(t *testing.T, w *segments.Writer, name string) error
		name      string
		segment   string
		wantCalls []string
	}{
		{
			name: "add of no members, set layout", segment: segPlain,
			call: func(t *testing.T, w *segments.Writer, name string) error {
				t.Helper()

				_, err := w.Add(instantCtx(t), name, nil)

				return wrapCall("add", err)
			},
			wantCalls: []string{lockPlain, "META " + plainMeta, unlockPlain},
		},
		{
			name: "add of no members, keys layout", segment: segCats,
			call: func(t *testing.T, w *segments.Writer, name string) error {
				t.Helper()

				_, err := w.Add(instantCtx(t), name, nil)

				return wrapCall("add", err)
			},
			wantCalls: []string{"LOCK cats", "META " + catsMeta, "UNLOCK cats"},
		},
		{
			name: "add stream of no ids, set layout", segment: segPlain,
			call: func(t *testing.T, w *segments.Writer, name string) error {
				t.Helper()

				_, err := w.AddStream(instantCtx(t), name, list(nil))

				return wrapCall("addstream", err)
			},
			wantCalls: []string{
				lockPlain, "META " + plainMeta, "SETPENDING " + plainMeta, unlockPlain,
				lockPlain, "CLEARPENDING " + plainMeta, unlockPlain,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			w := newWriter(t, mem)

			require.NoError(t, tt.call(t, w, tt.segment))
			assert.Equal(t, tt.wantCalls, mem.Calls())
			assert.Empty(t, mem.Members(refOf(tt.segment)))
		})
	}
}
