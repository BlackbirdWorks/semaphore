package segmentadmin_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

const (
	opApply   = "APPLY"
	opSetKeys = "SETKEYS"
	keysBase  = "semaphore:segment:cats:"
	metaKey   = "semaphore:segment:{cats}:meta"
)

// dataWrites are the calls that change the members of a segment, or announce a change.
func dataWrites(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(call string) bool {
		for _, op := range []string{opApply, opSADD, opSREM, opSetKeys, opUnlink, opSWAP, opSET, opEDIT} {
			if strings.HasPrefix(call, op+" ") {
				return false
			}
		}

		return true
	})
}

func keysTarget() *segmentadmin.Target {
	return &segmentadmin.Target{Name: "cats", Key: keysBase, Layout: redisproto.LayoutKeys}
}

type diffCase struct {
	prepare     func(f *admintest.Fake, cancel context.CancelFunc)
	target      *segmentadmin.Target
	name        string
	store       []string
	input       []string
	opts        segmentadmin.DiffOptions
	wantMembers []string
	wantErr     error
	want        segmentadmin.Report
	wantWrites  bool
	wantVersion bool
	wantLocked  bool
}

func diffCases() []diffCase {
	inPlace := segmentadmin.DiffOptions{Bump: true, Wait: instant}

	return []diffCase{
		{
			name: "an empty store takes the input in place", input: []string{"b", "a"}, opts: inPlace,
			wantMembers: []string{"a", "b"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 2, Accepted: 2, Added: 2, Writes: 1, Applied: 2},
		},
		{
			name: "the same members write nothing", store: []string{"a", "b"}, input: []string{"b", "a"}, opts: inPlace,
			wantMembers: []string{"a", "b"},
			want:        segmentadmin.Report{Read: 2, Accepted: 2, Unchanged: 2},
		},
		{
			name: "adds only", store: []string{"a"}, input: []string{"a", "b", "c"}, opts: inPlace,
			wantMembers: []string{"a", "b", "c"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 3, Accepted: 3, Added: 2, Unchanged: 1, Writes: 1, Applied: 2},
		},
		{
			name: "removes only", store: []string{"a", "b", "c"}, input: []string{"a"}, opts: inPlace,
			wantMembers: []string{"a"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Removed: 2, Unchanged: 1, Writes: 1, Applied: 2},
		},
		{
			name: "adds and removes", store: []string{"a", "b"}, input: []string{"b", "c"}, opts: inPlace,
			wantMembers: []string{"b", "c"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 2, Accepted: 2, Added: 1, Removed: 1, Unchanged: 1, Writes: 2, Applied: 2},
		},
		{
			name: "a lookup diff does not bump", store: []string{"a"}, input: []string{"b"},
			opts:        segmentadmin.DiffOptions{Wait: instant},
			wantMembers: []string{"b"}, wantWrites: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Added: 1, Removed: 1, Writes: 2, Applied: 2},
		},
		{
			name: "a large change swaps the set in", store: []string{"a", "b", "c", "d"}, input: []string{"a", "x", "y", "z"},
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant, SwapShare: 0.5, Token: runToken},
			wantMembers: []string{"a", "x", "y", "z"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 4, Accepted: 4, Added: 3, Removed: 3, Unchanged: 1, Writes: 2, Swapped: true},
		},
		{
			name: "a small change stays in place below the share", store: []string{"a", "b", "c", "d"},
			input: []string{"a", "b", "c", "x"}, opts: segmentadmin.DiffOptions{Bump: true, Wait: instant, SwapShare: 0.5},
			wantMembers: []string{"a", "b", "c", "x"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 4, Accepted: 4, Added: 1, Removed: 1, Unchanged: 3, Writes: 2, Applied: 2},
		},
		{
			name: "an empty input is refused", store: []string{"a"}, opts: inPlace, wantMembers: []string{"a"},
			wantErr: segmentadmin.ErrEmptyInput, want: segmentadmin.Report{Unchanged: 0},
		},
		{
			name: "an input of rejected lines is refused too", store: []string{"a"}, input: []string{"", "a\nb"},
			opts: inPlace, wantMembers: []string{"a"}, wantErr: segmentadmin.ErrEmptyInput,
			want: segmentadmin.Report{Read: 2, Rejected: segmentadmin.Rejections{Empty: 1, Invalid: 1}},
		},
		{
			name: "an empty input is applied when it is allowed", store: []string{"a", "b"},
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant, AllowEmpty: true},
			wantMembers: nil, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Removed: 2, Writes: 1, Applied: 2},
		},
		{
			name: "an empty input can swap the set away", store: []string{"a", "b"},
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant, AllowEmpty: true, SwapShare: 0.5},
			wantMembers: nil, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Removed: 2, Writes: 1, Swapped: true},
		},
		{
			name: "duplicates and rejected lines are counted", store: []string{"a"}, input: []string{"a", "a", "b", "b", ""},
			opts: inPlace, wantMembers: []string{"a", "b"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{
				Read: 5, Accepted: 4, Added: 1, Unchanged: 1, Duplicates: 2, Writes: 1, Applied: 1,
				Rejected: segmentadmin.Rejections{Empty: 1},
			},
		},
		{
			name: "scan pages that repeat do not matter", store: []string{"a", "b", "c", "d", "e"},
			input: []string{"a", "b", "c", "d", "f"}, opts: inPlace,
			prepare:     func(f *admintest.Fake, _ context.CancelFunc) { f.WithPageSize(2, true) },
			wantMembers: []string{"a", "b", "c", "d", "f"}, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 5, Accepted: 5, Added: 1, Removed: 1, Unchanged: 4, Writes: 2, Applied: 2},
		},
		{
			name: "a dry run reports and writes nothing", store: []string{"a"}, input: []string{"b"},
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant, DryRun: true},
			wantMembers: []string{"a"},
			want:        segmentadmin.Report{Read: 1, Accepted: 1, Added: 1, Removed: 1, DryRun: true},
		},
		{
			name: "another writer holds the lock", store: []string{"a"}, input: []string{"b"}, opts: inPlace,
			prepare:     func(f *admintest.Fake, _ context.CancelFunc) { f.Put(lockKey, otherToken) },
			wantMembers: []string{"a"}, wantErr: segmentadmin.ErrImportRunning, wantLocked: true,
		},
		{
			name: "a lock that is lost ends the run", store: []string{"a"}, input: []string{"b", "c"}, opts: inPlace,
			prepare: func(f *admintest.Fake, _ context.CancelFunc) {
				f.AfterCall(opApply, func() { f.Put(lockKey, otherToken) })
			},
			wantMembers: []string{"a", "b", "c"}, wantErr: segmentadmin.ErrLockLost, wantWrites: true,
			wantVersion: true, wantLocked: true,
			want: segmentadmin.Report{Read: 2, Accepted: 2, Added: 2, Writes: 2, Applied: 3},
		},
		{
			name: "a stopped context leaves the lock released", store: []string{"a"}, input: []string{"b"}, opts: inPlace,
			prepare: func(f *admintest.Fake, cancel context.CancelFunc) {
				f.AfterCall(opApply, cancel)
			},
			wantMembers: []string{"a", "b"}, wantErr: context.Canceled, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Added: 1, Writes: 1, Applied: 1},
		},
		{
			name: "a failed batch is partial and still announced", store: []string{"a"}, input: []string{"b"},
			opts:        inPlace,
			prepare:     func(f *admintest.Fake, _ context.CancelFunc) { f.Fail(opApply, 1) },
			wantMembers: []string{"a"}, wantErr: segmentadmin.ErrPartial, wantWrites: true, wantVersion: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Writes: 1, Applied: 1},
		},
		{
			name: "the keys layout adds and removes member keys", target: keysTarget(),
			opts: segmentadmin.DiffOptions{Wait: instant, Reserved: []string{metaKey}}, input: []string{"b", "c"},
			prepare: func(f *admintest.Fake, _ context.CancelFunc) {
				_, _ = f.SetKeys(context.Background(), []string{keysBase + "a", keysBase + "b", metaKey, keysBase})
			},
			wantWrites: true,
			want:       segmentadmin.Report{Read: 2, Accepted: 2, Added: 1, Removed: 1, Unchanged: 1, Writes: 2, Applied: 2},
		},
	}
}

func (tt *diffCase) arrange(f *admintest.Fake, cancel context.CancelFunc) {
	ctx := context.Background()

	if tt.target == nil && len(tt.store) > 0 {
		_, _ = f.SAdd(ctx, liveKey, tt.store, 0)
	}

	if tt.prepare != nil {
		tt.prepare(f, cancel)
	}
}

func TestDiff(t *testing.T) {
	t.Parallel()

	for _, tt := range diffCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := admintest.New()
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)

			tt.arrange(f, cancel)

			target := tt.target
			if target == nil {
				target = vipTarget()
			}

			before := len(f.Calls())

			rep, err := segmentadmin.Diff(ctx, f, target, segmentadmin.NewSliceSource(tt.input), tt.opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.NotNil(t, rep)

			assert.Equal(t, tt.want.Read, rep.Read)
			assert.Equal(t, tt.want.Accepted, rep.Accepted)
			assert.Equal(t, tt.want.Added, rep.Added)
			assert.Equal(t, tt.want.Removed, rep.Removed)
			assert.Equal(t, tt.want.Unchanged, rep.Unchanged)
			assert.Equal(t, tt.want.Duplicates, rep.Duplicates)
			assert.Equal(t, tt.want.Writes, rep.Writes)
			assert.Equal(t, tt.want.Swapped, rep.Swapped)
			assert.Equal(t, tt.want.DryRun, rep.DryRun)
			assert.Equal(t, tt.want.Rejected, rep.Rejected)
			assert.Equal(t, tt.wantVersion, rep.Version != "")
			assert.Equal(t, tt.wantWrites, len(dataWrites(f.Calls()[before:])) > 0, "writes: %v", f.Calls()[before:])
			assert.Equal(t, tt.wantLocked, slices.Contains(f.Keys(), lockKey), "the lock key")

			if tt.target == nil {
				assert.Equal(t, nonNil(tt.wantMembers), nonNil(f.Members(liveKey)))
			}
		})
	}
}

func TestDiff_keysLayout(t *testing.T) {
	t.Parallel()

	f := admintest.New()
	_, err := f.SetKeys(t.Context(), []string{keysBase + "a", keysBase + "b", metaKey, keysBase, "other:x"})
	require.NoError(t, err)

	opts := segmentadmin.DiffOptions{Wait: instant, Reserved: []string{metaKey}}

	rep, err := segmentadmin.Diff(t.Context(), f, keysTarget(), segmentadmin.NewSliceSource([]string{"b", "c"}), opts)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Added)
	assert.Equal(t, int64(1), rep.Removed)
	assert.Equal(t, []string{"other:x", keysBase, keysBase + "b", keysBase + "c", metaKey}, f.Keys())

	// the same input again writes nothing
	before := len(f.Calls())

	rep, err = segmentadmin.Diff(t.Context(), f, keysTarget(), segmentadmin.NewSliceSource([]string{"c", "b"}), opts)
	require.NoError(t, err)
	assert.Equal(t, int64(2), rep.Unchanged)
	assert.Empty(t, dataWrites(f.Calls()[before:]))
}

func TestDiff_normalizes(t *testing.T) {
	t.Parallel()

	f := admintest.New()
	_, err := f.SAdd(t.Context(), liveKey, []string{"a", "b"}, 0)
	require.NoError(t, err)

	target := vipTarget()
	target.Normalize = resolver.NormalizeTrimLower
	target.MaxIDBytes = 4

	rep, err := segmentadmin.Diff(t.Context(), f, target,
		segmentadmin.NewSliceSource([]string{" A ", "B", "toolong", "\xff"}), segmentadmin.DiffOptions{Wait: instant})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, f.Members(liveKey))
	assert.Equal(t, int64(2), rep.Unchanged)
	assert.Equal(t, segmentadmin.Rejections{TooLong: 1, Invalid: 1}, rep.Rejected)
}

type failingSource struct{ err error }

func (s failingSource) Next() (segmentadmin.Record, error) { return segmentadmin.Record{}, s.err }

var errSource = errors.New("source failed")

func TestDiff_failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prepare func(f *admintest.Fake)
		src     segmentadmin.Source
		opts    segmentadmin.DiffOptions
		wantErr error
	}{
		{
			name: "the input fails", src: failingSource{err: errSource}, wantErr: errSource,
		},
		{
			name: "the store cannot be read", prepare: func(f *admintest.Fake) { f.Fail("SSCAN", 1) },
			src: segmentadmin.NewSliceSource([]string{"a"}), wantErr: admintest.ErrInjected,
		},
		{
			name: "the lock cannot be taken", prepare: func(f *admintest.Fake) { f.FailFrom("LOCK", 1) },
			src: segmentadmin.NewSliceSource([]string{"a"}), wantErr: admintest.ErrInjected,
		},
		{
			name: "a lock that is taken after a lost reply is released", prepare: func(f *admintest.Fake) { f.LoseReply("LOCK", 1, true) },
			src: segmentadmin.NewSliceSource([]string{"a"}), wantErr: admintest.ErrLostReply,
		},
		{
			name: "the swap fails", prepare: func(f *admintest.Fake) { f.FailFrom("SWAP", 1) },
			src:     segmentadmin.NewSliceSource([]string{"a"}),
			opts:    segmentadmin.DiffOptions{SwapShare: 0.5},
			wantErr: admintest.ErrInjected,
		},
		{
			name: "the bump fails", prepare: func(f *admintest.Fake) { f.FailFrom("SET", 1) },
			src:     segmentadmin.NewSliceSource([]string{"a"}),
			opts:    segmentadmin.DiffOptions{Bump: true},
			wantErr: segmentadmin.ErrNotBumped,
		},
		{name: "bad batch size", src: segmentadmin.NewSliceSource(nil), opts: segmentadmin.DiffOptions{BatchSize: -1}, wantErr: segmentadmin.ErrBadOptions},
		{name: "bad pipeline", src: segmentadmin.NewSliceSource(nil), opts: segmentadmin.DiffOptions{Pipeline: -1}, wantErr: segmentadmin.ErrBadOptions},
		{name: "bad share", src: segmentadmin.NewSliceSource(nil), opts: segmentadmin.DiffOptions{SwapShare: 2}, wantErr: segmentadmin.ErrBadOptions},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := admintest.New()
			if tt.prepare != nil {
				tt.prepare(f)
			}

			tt.opts.Wait = instant

			_, err := segmentadmin.Diff(t.Context(), f, vipTarget(), tt.src, tt.opts)
			require.ErrorIs(t, err, tt.wantErr)
			assert.NotContains(t, f.Keys(), lockKey)
		})
	}
}

func TestDiff_batches(t *testing.T) {
	t.Parallel()

	f := admintest.New()
	ids := make([]string, 0, 25)

	for i := range 25 {
		ids = append(ids, "id-"+string(rune('a'+i)))
	}

	rep, err := segmentadmin.Diff(t.Context(), f, vipTarget(), segmentadmin.NewSliceSource(ids),
		segmentadmin.DiffOptions{Wait: instant, BatchSize: 4, Pipeline: 2})
	require.NoError(t, err)

	// 25 ids, 4 to a command: 7 commands, sent 2 to a round trip
	assert.Equal(t, 7, countCalls(f.Calls(), opApply+" "+liveKey))
	assert.Equal(t, int64(7), rep.Writes)
	assert.Equal(t, int64(25), rep.Added)
}

func TestApplyIDs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare     func(f *admintest.Fake, cancel context.CancelFunc)
		target      *segmentadmin.Target
		src         segmentadmin.Source
		name        string
		store       []string
		opts        segmentadmin.DiffOptions
		wantMembers []string
		wantErr     error
		want        segmentadmin.Report
		remove      bool
		wantVersion bool
		wantWrites  bool
	}{
		{
			name: "add counts the new ids", store: []string{"a"}, src: segmentadmin.NewSliceSource([]string{"a", "b", "c"}),
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant},
			wantMembers: []string{"a", "b", "c"}, wantVersion: true, wantWrites: true,
			want: segmentadmin.Report{Read: 3, Accepted: 3, Added: 2, Unchanged: 1, Applied: 3, Writes: 1},
		},
		{
			name: "add of members that are there writes the batch and does not bump", store: []string{"a"},
			src:         segmentadmin.NewSliceSource([]string{"a"}),
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant},
			wantMembers: []string{"a"}, wantWrites: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Unchanged: 1, Applied: 1, Writes: 1},
		},
		{
			name: "remove counts the ids that were there", store: []string{"a", "b"}, remove: true,
			src:         segmentadmin.NewSliceSource([]string{"b", "z", ""}),
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant},
			wantMembers: []string{"a"}, wantVersion: true, wantWrites: true,
			want: segmentadmin.Report{
				Read: 3, Accepted: 2, Removed: 1, Unchanged: 1, Applied: 2, Writes: 1,
				Rejected: segmentadmin.Rejections{Empty: 1},
			},
		},
		{
			name: "a lookup add does not bump", src: segmentadmin.NewSliceSource([]string{"a"}),
			opts:        segmentadmin.DiffOptions{Wait: instant},
			wantMembers: []string{"a"}, wantWrites: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Added: 1, Applied: 1, Writes: 1},
		},
		{
			name: "small batches go in one round trip", src: segmentadmin.NewSliceSource([]string{"a", "b", "c", "d", "e"}),
			opts:        segmentadmin.DiffOptions{Wait: instant, BatchSize: 2, Pipeline: 2},
			wantMembers: []string{"a", "b", "c", "d", "e"}, wantWrites: true,
			want: segmentadmin.Report{Read: 5, Accepted: 5, Added: 5, Applied: 5, Writes: 3},
		},
		{
			name: "the keys layout creates member keys", target: keysTarget(),
			src:        segmentadmin.NewSliceSource([]string{"a", "b"}),
			opts:       segmentadmin.DiffOptions{Wait: instant},
			wantWrites: true,
			want:       segmentadmin.Report{Read: 2, Accepted: 2, Added: 2, Applied: 2, Writes: 1},
		},
		{
			name: "a dry run writes nothing", src: segmentadmin.NewSliceSource([]string{"a"}),
			opts: segmentadmin.DiffOptions{Wait: instant, DryRun: true},
			want: segmentadmin.Report{Read: 1, Accepted: 1, Applied: 1, Unchanged: 1, DryRun: true},
		},
		{
			name: "another writer holds the lock", src: segmentadmin.NewSliceSource([]string{"a"}),
			opts:    segmentadmin.DiffOptions{Wait: instant},
			prepare: func(f *admintest.Fake, _ context.CancelFunc) { f.Put(lockKey, otherToken) },
			wantErr: segmentadmin.ErrImportRunning,
		},
		{
			name: "a failed input after a batch is partial and announced", wantErr: segmentadmin.ErrPartial,
			src:         &lateFailure{ids: []string{"a", "b"}},
			opts:        segmentadmin.DiffOptions{Bump: true, Wait: instant, BatchSize: 1, Pipeline: 1},
			wantMembers: []string{"a", "b"}, wantVersion: true, wantWrites: true,
			want: segmentadmin.Report{Read: 2, Accepted: 2, Added: 2, Applied: 2, Writes: 2},
		},
		{
			name: "a stopped context is partial", src: segmentadmin.NewSliceSource([]string{"a", "b"}),
			opts:    segmentadmin.DiffOptions{Bump: true, Wait: instant, BatchSize: 1, Pipeline: 1},
			prepare: func(f *admintest.Fake, cancel context.CancelFunc) { f.AfterCall(opApply, cancel) },
			wantErr: context.Canceled, wantMembers: []string{"a"}, wantVersion: true, wantWrites: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Added: 1, Applied: 1, Writes: 1},
		},
		{
			name: "a failed batch is partial", src: segmentadmin.NewSliceSource([]string{"a"}),
			opts:    segmentadmin.DiffOptions{Bump: true, Wait: instant},
			prepare: func(f *admintest.Fake, _ context.CancelFunc) { f.Fail(opApply, 1) },
			wantErr: segmentadmin.ErrPartial, wantVersion: true, wantWrites: true,
			want: segmentadmin.Report{Read: 1, Accepted: 1, Applied: 1, Writes: 1},
		},
		{
			name: "a source that fails at once writes nothing", src: failingSource{err: errSource}, wantErr: errSource,
			opts: segmentadmin.DiffOptions{Wait: instant},
		},
		{
			name: "bad options", src: segmentadmin.NewSliceSource(nil), opts: segmentadmin.DiffOptions{BatchSize: -1},
			wantErr: segmentadmin.ErrBadOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := admintest.New()
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)

			if len(tt.store) > 0 {
				_, err := f.SAdd(ctx, liveKey, tt.store, 0)
				require.NoError(t, err)
			}

			if tt.prepare != nil {
				tt.prepare(f, cancel)
			}

			target := tt.target
			if target == nil {
				target = vipTarget()
			}

			before := len(f.Calls())

			rep, err := segmentadmin.ApplyIDs(ctx, f, target, tt.src, tt.remove, tt.opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			if rep == nil {
				return
			}

			assert.Equal(t, tt.want.Read, rep.Read)
			assert.Equal(t, tt.want.Accepted, rep.Accepted)
			assert.Equal(t, tt.want.Added, rep.Added)
			assert.Equal(t, tt.want.Removed, rep.Removed)
			assert.Equal(t, tt.want.Unchanged, rep.Unchanged)
			assert.Equal(t, tt.want.Applied, rep.Applied)
			assert.Equal(t, tt.want.Writes, rep.Writes)
			assert.Equal(t, tt.want.DryRun, rep.DryRun)
			assert.Equal(t, tt.want.Rejected, rep.Rejected)
			assert.Equal(t, tt.wantVersion, rep.Version != "")
			assert.Equal(t, tt.wantWrites, len(dataWrites(f.Calls()[before:])) > 0, "writes: %v", f.Calls()[before:])

			if tt.target == nil && tt.wantErr != segmentadmin.ErrBadOptions {
				assert.Equal(t, nonNil(tt.wantMembers), nonNil(f.Members(liveKey)))
			}
		})
	}
}

// lateFailure gives its ids, then fails.
type lateFailure struct {
	ids  []string
	next int
}

func (l *lateFailure) Next() (segmentadmin.Record, error) {
	if l.next < len(l.ids) {
		l.next++

		return segmentadmin.Record{ID: l.ids[l.next-1], Line: l.next}, nil
	}

	return segmentadmin.Record{}, errSource
}
