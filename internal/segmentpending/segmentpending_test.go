package segmentpending_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	segVIP     = "vip"
	segNope    = "nope"
	vipKey     = "semaphore:segment:{vip}"
	vipVersion = "semaphore:segment:vip:version"
	vipMeta    = "semaphore:segment:{vip}:meta"
	owner      = "mark-owner"
	pendingKey = "pending"
)

var errStep = errors.New("the step failed")

func vipRef() *store.Ref { return &store.Ref{Name: segVIP, Key: vipKey, Layout: store.LayoutSet} }

func ctxOf(t *testing.T) context.Context {
	t.Helper()

	return segmentstest.WithInstantWaits(t.Context())
}

func newWriter(t *testing.T, mem store.Store) *segments.Writer {
	t.Helper()

	writer, err := segments.New(mem, []segments.Definition{
		{Name: segVIP, Mode: segments.ModeSnapshot, VersionKey: vipVersion},
	})
	require.NoError(t, err)

	return writer
}

// mark sets a pending mark under a lock that the caller holds, as the swap import of the CLI does.
func mark(t *testing.T, mem *segmentstest.Memory, writer *segments.Writer, name string) (segmentpending.Mark, error) {
	t.Helper()

	held, err := mem.Lock(ctxOf(t), vipRef(), owner, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	defer func() { require.NoError(t, mem.Unlock(ctxOf(t), vipRef(), owner)) }()

	got, err := segmentpending.MarkPending(ctxOf(t), writer, name, owner)
	if err != nil {
		return got, fmt.Errorf("mark: %w", err)
	}

	return got, nil
}

func TestMarkPending(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr           error
		setup             func(*segmentstest.Memory)
		name              string
		segment           string
		wantReplaced      bool
		wantPendingInHash bool
	}{
		{name: "no mark yet", segment: segVIP, wantPendingInHash: true},
		{
			name: "a mark that is there is replaced", segment: segVIP, wantReplaced: true, wantPendingInHash: true,
			setup: func(mem *segmentstest.Memory) { mem.Mark(vipMeta, "old") },
		},
		{
			name: "the write fails", segment: segVIP, wantErr: segments.ErrNotMarked,
			setup: func(mem *segmentstest.Memory) { mem.FailFrom("SETPENDING", 1) },
		},
		{name: "unknown segment", segment: segNope, wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.setup != nil {
				tt.setup(mem)
			}

			got, err := mark(t, mem, newWriter(t, mem), tt.segment)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, got.ID)
			} else {
				require.NoError(t, err)
				assert.NotEmpty(t, got.ID)
				assert.Equal(t, got.ID, mem.Hash(vipMeta)[pendingKey], "the store holds the mark that was returned")
			}

			assert.Equal(t, tt.wantReplaced, got.Replaced)

			_, has := mem.Hash(vipMeta)[pendingKey]
			assert.Equal(t, tt.wantPendingInHash, has)
		})
	}

	t.Run("a lock of another holder", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		mem.Hold(vipRef(), "someone-else")

		_, err := segmentpending.MarkPending(ctxOf(t), newWriter(t, mem), segVIP, owner)
		require.ErrorIs(t, err, segments.ErrLockLost)
		assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
	})
}

func TestRecordAdopted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		foreign     string
		storeFail   string
		wantVersion string
		useZero     bool
		unknown     bool
		wantAdopted bool
	}{
		{name: "own mark", wantVersion: "1"},
		{name: "a mark left by another run is adopted", foreign: "other-run", wantAdopted: true, wantVersion: "1"},
		{name: "the zero mark", useZero: true, wantErr: segmentpending.ErrNoPendingMark},
		{name: "unknown segment", unknown: true, wantErr: segments.ErrUnknownSegment},
		{name: "the read fails", storeFail: "META", wantErr: segments.ErrMetaUnreadable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(vipRef(), "a", "b")

			writer := newWriter(t, mem)

			got, err := mark(t, mem, writer, segVIP)
			require.NoError(t, err)

			if tt.foreign != "" {
				mem.Mark(vipMeta, tt.foreign)
			}

			if tt.useZero {
				got = segmentpending.Mark{}
			}

			name := segVIP
			if tt.unknown {
				name = segNope
			}

			if tt.storeFail != "" {
				mem.Fail(tt.storeFail, 1)
			}

			rep, adopted, err := segmentpending.RecordAdopted(ctxOf(t), writer, name, got)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.False(t, adopted)
				assert.Empty(t, mem.Version(vipVersion), "no signal")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantAdopted, adopted)
			assert.NotEmpty(t, rep.Announced)
			assert.Equal(t, tt.wantVersion, mem.Hash(vipMeta)["version"])
			assert.Equal(t, "2", mem.Hash(vipMeta)["members"])
			assert.NotContains(t, mem.Hash(vipMeta), pendingKey, "the mark is ended")
		})
	}
}

func TestRecord(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		opts         []segmentpending.RecordOption
		wantAnnounce bool
	}{
		{name: "the record writes the key", wantAnnounce: true},
		{name: "a nil option is ignored", opts: []segmentpending.RecordOption{nil}, wantAnnounce: true},
		{name: "the change wrote the key", opts: []segmentpending.RecordOption{segmentpending.WithKeyWritten()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(vipRef(), "a", "b")

			writer := newWriter(t, mem)
			got, err := mark(t, mem, writer, segVIP)
			require.NoError(t, err)

			rep, err := segmentpending.Record(ctxOf(t), writer, segVIP, got, tt.opts...)
			require.NoError(t, err)
			assert.Equal(t, int64(1), rep.MetaWritten)
			assert.Equal(t, tt.wantAnnounce, rep.Announced != "")
			assert.Equal(t, tt.wantAnnounce, mem.Version(vipVersion) != "")
		})
	}

	t.Run("no mark is present", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		_, err := segmentpending.Record(ctxOf(t), newWriter(t, mem), segVIP, segmentpending.Mark{})
		require.ErrorIs(t, err, segmentpending.ErrNoPendingMark)
	})
}

func TestUnmark(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		old         string
		takeOver    string
		useZero     bool
		storeFail   bool
		wantPending bool
	}{
		{name: "own mark is cleared"},
		{name: "a mark that replaced another stays", old: "old", wantPending: true},
		{name: "another writer's later mark stays", takeOver: "later", wantPending: true},
		{name: "the zero mark", useZero: true, wantErr: segmentpending.ErrNoPendingMark, wantPending: true},
		{name: "the clear fails", storeFail: true, wantErr: segments.ErrMetaNotWritten, wantPending: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.old != "" {
				mem.Mark(vipMeta, tt.old)
			}

			writer := newWriter(t, mem)
			got, err := mark(t, mem, writer, segVIP)
			require.NoError(t, err)

			if tt.takeOver != "" {
				mem.Mark(vipMeta, tt.takeOver)
			}

			if tt.useZero {
				got = segmentpending.Mark{}
			}

			if tt.storeFail {
				mem.FailFrom("CLEARPENDING", 1)
			}

			err = segmentpending.Unmark(ctxOf(t), writer, segVIP, got)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			_, has := mem.Hash(vipMeta)[pendingKey]
			assert.Equal(t, tt.wantPending, has)
		})
	}

	t.Run("unknown segment", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		err := segmentpending.Unmark(ctxOf(t), newWriter(t, mem), segNope, segmentpending.Mark{ID: "x"})
		require.ErrorIs(t, err, segments.ErrUnknownSegment)
	})
}

func TestBeforeWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		stepErr     error
		name        string
		input       []string
		options     []segments.CallOption
		wantMembers []string
		wantRuns    int
	}{
		{name: "runs once before the write", input: []string{"a", "x"}, wantRuns: 1, wantMembers: []string{"a", "x"}},
		{
			name: "a failing step writes nothing", input: []string{"a", "x"}, stepErr: errStep, wantErr: errStep,
			wantRuns: 1, wantMembers: []string{"a", "b"},
		},
		{
			name: "a dry run runs none", input: []string{"a", "x"},
			options:     []segments.CallOption{segments.WithDryRun()},
			wantMembers: []string{"a", "b"},
		},
		{name: "equal input runs none", input: []string{"a", "b"}, wantMembers: []string{"a", "b"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(vipRef(), "a", "b")

			runs := 0
			seen := []string(nil)
			writer := newWriter(t, mem)
			step := segmentpending.BeforeWrite(writer, func(context.Context) error {
				runs++
				seen = mem.Members(vipRef())

				return tt.stepErr
			})

			_, err := writer.Set(ctxOf(t), segVIP, tt.input, append(tt.options, step)...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantRuns, runs)
			assert.ElementsMatch(t, tt.wantMembers, mem.Members(vipRef()))

			if runs > 0 {
				assert.ElementsMatch(t, []string{"a", "b"}, seen, "the step runs before the first write")
			}
		})
	}
}
