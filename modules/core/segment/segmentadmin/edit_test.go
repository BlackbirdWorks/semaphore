package segmentadmin_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

const lineBreakID = "a\nb"

const memberPrefix = "semaphore:segment:members:"

// editCase is one row of TestEdit.
type editCase struct {
	wantErr         error
	name            string
	wantText        string
	failOp          string
	loseOp          string
	input           string
	preload         []string
	wantSet         []string
	wantKeys        []string
	args            []string
	wantRejected    segmentadmin.Rejections
	wantAdded       int64
	failNth         int
	batch           int
	wantRemoved     int64
	lockHeld        bool
	cancelAfterEdit bool
	failAll         bool
	keys            bool
	remove          bool
	wantVersioned   bool
}

// prepare builds the store, the target and the input of a row.
func (tt *editCase) prepare(
	t *testing.T,
	cancel context.CancelFunc,
) (*admintest.Fake, *segmentadmin.Target, *testSource) {
	t.Helper()

	store := admintest.New()
	if len(tt.preload) > 0 {
		_, err := store.SAdd(t.Context(), liveKey, tt.preload, 0)
		require.NoError(t, err)
	}

	target := vipTarget()
	target.Normalize = resolver.NormalizeTrimLower

	if tt.keys {
		target = &segmentadmin.Target{Key: memberPrefix, Layout: redissegment.LayoutKeys, VersionKey: versionKey}

		if tt.remove {
			_, err := store.SetKeys(t.Context(), []string{memberPrefix + "a"})
			require.NoError(t, err)
		}
	}

	switch {
	case tt.failOp != "" && tt.failAll:
		store.FailFrom(tt.failOp, 1)
	case tt.failOp != "":
		store.Fail(tt.failOp, max(tt.failNth, 1))
	}

	if tt.loseOp != "" {
		store.LoseReply(tt.loseOp, 1, false)
	}

	if tt.lockHeld {
		store.Put(lockKey, otherToken)
	}

	if tt.cancelAfterEdit {
		store.AfterCall(opEDIT, cancel)
	}

	if tt.args != nil {
		return store, target, &testSource{Source: segmentadmin.NewSliceSource(tt.args)}
	}

	reader, err := segmentadmin.NewReader(strings.NewReader(tt.input), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	return store, target, &testSource{Source: reader}
}

// testSource is the input of a row: a file or the arguments.
type testSource struct {
	segmentadmin.Source
}

func editCases() []editCase {
	return []editCase{
		{
			name: "add to a set", input: inputAB, preload: []string{"x"}, wantSet: []string{"a", "b", "x"},
			wantAdded: 2, wantRejected: segmentadmin.Rejections{}, wantVersioned: true,
		},
		{
			name: "add in batches", input: inputABC, batch: 2, wantSet: []string{"a", "b", "c"}, wantAdded: 3,
			wantRejected: segmentadmin.Rejections{}, wantVersioned: true,
		},
		{
			name: "remove from a set", input: "a\nzz\n\n", remove: true, preload: []string{"a", "b"},
			wantSet: []string{"b"}, wantRemoved: 1, wantVersioned: true,
			wantRejected: segmentadmin.Rejections{Empty: 1},
		},
		{
			name:          "add member keys",
			input:         inputAB,
			keys:          true,
			wantKeys:      []string{memberPrefix + "a", memberPrefix + "b"},
			wantAdded:     2,
			wantRejected:  segmentadmin.Rejections{},
			wantVersioned: true,
		},
		{
			name: "remove member keys", input: "a\n", keys: true, remove: true, wantRemoved: 1,
			wantRejected: segmentadmin.Rejections{}, wantVersioned: true,
		},
		{
			name:         "nothing accepted changes nothing",
			input:        "\n",
			wantRejected: segmentadmin.Rejections{Empty: 1},
		},
		{
			name: "a failed first batch may have been applied: the version is bumped", input: "a\n", failOp: opEDIT,
			wantErr: segmentadmin.ErrPartial, wantText: "0 of 1 ids confirmed", wantVersioned: true,
		},
		{
			name: "a lost reply may hide an applied batch: the version is bumped", input: "a\n", loseOp: opEDIT,
			wantErr: segmentadmin.ErrPartial, wantSet: []string{"a"}, wantVersioned: true,
		},
		{
			name: "an edit while an import holds the lock is refused and nothing is bumped", input: "a\n",
			lockHeld: true, preload: []string{"x"}, wantErr: segmentadmin.ErrImportRunning, wantSet: []string{"x"},
		},
		{
			name: "a failed bump is reported", input: "a\n", failOp: opSET, failAll: true,
			wantErr: segmentadmin.ErrNotBumped,
			wantSet: []string{"a"}, wantAdded: 1, wantRejected: segmentadmin.Rejections{},
		},
		{
			name: "ids of the command line are never joined", args: []string{lineBreakID, "ok", "t\x00"},
			wantSet: []string{"ok"}, wantAdded: 1, wantRejected: segmentadmin.Rejections{Invalid: 2},
			wantVersioned: true,
		},
		{
			name:          "a failure after a batch bumps the version and says how much was applied",
			input:         inputABC,
			batch:         1,
			failOp:        opEDIT,
			failNth:       2,
			wantErr:       segmentadmin.ErrPartial,
			wantText:      "1 of 2 ids confirmed",
			wantSet:       []string{"a"},
			wantRejected:  segmentadmin.Rejections{},
			wantVersioned: true,
		},
		{
			name:            "an edit stopped right after its last batch still bumps the version",
			input:           "a\n",
			cancelAfterEdit: true,
			wantSet:         []string{"a"},
			wantAdded:       1,
			wantVersioned:   true,
		},
		{name: "bad batch size", input: "a\n", batch: -1, wantErr: segmentadmin.ErrBadOptions},
	}
}

func TestStat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		want      segmentadmin.Stats
		limit     int
		keys      bool
		noVersion bool
	}{
		{
			name: "a set",
			want: segmentadmin.Stats{Exists: true, Count: 3, Version: "v1", HasVersion: true, TTL: time.Minute},
		},
		{
			name:      "a set without a version key",
			noVersion: true,
			want:      segmentadmin.Stats{Exists: true, Count: 3, TTL: time.Minute},
		},
		{
			name:  "member keys",
			keys:  true,
			limit: 10,
			want:  segmentadmin.Stats{Exists: true, Count: 2, Version: "v1", HasVersion: true},
		},
		{
			name:  "member keys over the bound",
			keys:  true,
			limit: 1,
			want:  segmentadmin.Stats{Exists: true, Count: 1, AtLeast: true, Version: "v1", HasVersion: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			ctx := t.Context()

			_, err := store.SAdd(ctx, liveKey, []string{"a", "b", "c"}, time.Minute)
			require.NoError(t, err)
			_, err = store.SetKeys(ctx, []string{memberPrefix + "a", memberPrefix + "b"})
			require.NoError(t, err)
			require.NoError(t, store.SetValue(ctx, versionKey, "v1"))

			target := vipTarget()
			if tt.keys {
				target = &segmentadmin.Target{
					Key:        memberPrefix,
					Layout:     redissegment.LayoutKeys,
					VersionKey: versionKey,
				}
			}

			if tt.noVersion {
				target.VersionKey = ""
			}

			got, err := segmentadmin.Stat(ctx, store, target, tt.limit)
			require.NoError(t, err)
			assert.Equal(t, tt.want, *got)
		})
	}
}

func TestEdit(t *testing.T) {
	t.Parallel()

	for _, tt := range editCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			store, target, source := tt.prepare(t, cancel)

			rep, err := segmentadmin.Edit(ctx, store, target, source, tt.remove,
				segmentadmin.EditOptions{BatchSize: tt.batch, Wait: instant})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantText)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantAdded, rep.Added)
				assert.Equal(t, tt.wantRemoved, rep.Removed)
				assert.Equal(t, tt.wantRejected, rep.Rejected)
			}

			if !tt.keys {
				assert.Equal(t, tt.wantSet, nonNil(store.Members(liveKey)))
			}

			if tt.wantKeys != nil {
				assert.Subset(t, store.Keys(), tt.wantKeys)
			}

			_, ok, _ := store.Value(t.Context(), versionKey)
			assert.Equal(t, tt.wantVersioned, ok)
		})
	}
}

func TestStat_failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		failOp string
		keys   bool
	}{
		{name: "ttl", failOp: "PTTL"},
		{name: "cardinality", failOp: "SCARD"},
		{name: "scan", failOp: "SCAN", keys: true},
		{name: "version", failOp: opGET},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			_, err := store.SAdd(t.Context(), liveKey, []string{"a"}, 0)
			require.NoError(t, err)

			store.Fail(tt.failOp, 1)

			target := vipTarget()
			if tt.keys {
				target = &segmentadmin.Target{Key: memberPrefix, Layout: redissegment.LayoutKeys}
			}

			_, err = segmentadmin.Stat(t.Context(), store, target, 0)
			require.ErrorIs(t, err, admintest.ErrInjected)
		})
	}
}

// TestEdit_settlesBeforeTheBump checks the order of a stopped edit: the run stops sending, gives the batch that
// may be in flight a moment, and only then announces the change with the version bump.
func TestEdit_settlesBeforeTheBump(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	store.Fail(opEDIT, 1)

	var callsAtWait []int

	wait := func(context.Context, time.Duration) error {
		callsAtWait = append(callsAtWait, len(store.Calls()))

		return nil
	}

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Edit(t.Context(), store, vipTarget(), reader, false, segmentadmin.EditOptions{Wait: wait})
	require.ErrorIs(t, err, segmentadmin.ErrPartial)
	require.ErrorContains(t, err, "segment bump")

	calls := store.Calls()

	require.NotEmpty(t, callsAtWait)
	assert.Equal(t, "SET "+versionKey, calls[len(calls)-1])
	assert.Equal(t, len(calls)-1, callsAtWait[0], "the pause comes after the batch and before the bump")
}

func syncSource(objs *admintest.Objects) *segmentadmin.ObjectSource {
	return segmentadmin.NewObjectSource(objs, segmentadmin.ObjectRef{Bucket: bucket, Key: dirMember, Prefix: true}, 0)
}

func countOf(calls []string, want string) int {
	total := 0

	for _, call := range calls {
		if strings.HasPrefix(call, want) {
			total++
		}
	}

	return total
}

// runSyncRounds runs the rounds in sequence and returns their outcomes. The second round is preceded by between.
func runSyncRounds(
	ctx context.Context, t *testing.T, store *admintest.Fake, objs *admintest.Objects, opts *segmentadmin.SyncOptions,
	rounds int, between func(*admintest.Fake, *admintest.Objects),
) []segmentadmin.Outcome {
	t.Helper()

	got := make([]segmentadmin.Outcome, 0, rounds)

	for i := range rounds {
		if i == 1 && between != nil {
			between(store, objs)
		}

		before := len(store.Calls())
		round := segmentadmin.SyncRound(ctx, store, vipTarget(), syncSource(objs), opts)
		got = append(got, round.Outcome)

		assert.Equal(
			t,
			round.Outcome == segmentadmin.OutcomeFailed || round.Outcome == segmentadmin.OutcomeStopped,
			round.Err != nil,
		)

		if round.Outcome == segmentadmin.OutcomeUnchanged {
			assert.Equal(
				t,
				[]string{"GET " + sourceKey},
				store.Calls()[before:],
				"an unchanged round writes nothing",
			)
		}
	}

	return got
}

// TestSyncRound runs rounds of a sync in sequence: each row is a scenario and the outcomes of its rounds.
func TestSyncRound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare      func(ctx context.Context, store *admintest.Fake, objs *admintest.Objects) context.Context
		between      func(store *admintest.Fake, objs *admintest.Objects)
		name         string
		wantLog      string
		wantOutcomes []segmentadmin.Outcome
		wantLive     []string
		wantSwaps    int
		wantWarn     bool
	}{
		{
			name:         "the first run imports, the second finds the source unchanged",
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeChanged, segmentadmin.OutcomeUnchanged},
			wantLive:     []string{"a1", "b1"}, wantSwaps: 1,
		},
		{
			name: "a changed object is imported once",
			between: func(_ *admintest.Fake, objs *admintest.Objects) {
				objs.Put(keyB, []byte("b2\n"), false)
			},
			wantOutcomes: []segmentadmin.Outcome{
				segmentadmin.OutcomeChanged, segmentadmin.OutcomeChanged, segmentadmin.OutcomeUnchanged,
			},
			wantLive: []string{"a1", "b2"}, wantSwaps: 2,
		},
		{
			name: "a source that equals the stored fingerprint is not imported",
			prepare: func(ctx context.Context, store *admintest.Fake, objs *admintest.Objects) context.Context {
				fp, err := syncSource(objs).Fingerprint(ctx)
				if err != nil {
					return ctx
				}

				store.Put(sourceKey, fp)

				return ctx
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeUnchanged},
			wantLive:     []string{memberJunk},
		},
		{
			name: "a set that another import replaced is imported again",
			between: func(store *admintest.Fake, _ *admintest.Objects) {
				_, err := segmentadmin.Import(context.Background(), store, vipTarget(),
					segmentadmin.NewSliceSource([]string{"z"}), segmentadmin.ImportOptions{})
				if err != nil {
					store.Put(sourceKey, "import failed")
				}
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeChanged, segmentadmin.OutcomeChanged},
			wantLive:     []string{"a1", "b1"}, wantSwaps: 3,
		},
		{
			name: "another import holds the lock",
			prepare: func(ctx context.Context, store *admintest.Fake, _ *admintest.Objects) context.Context {
				store.Put(lockKey, otherToken)

				return ctx
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeSkipped},
			wantLive:     []string{memberJunk}, wantWarn: true, wantLog: "holds the lock",
		},
		{
			name: "a failed read keeps the previous set",
			prepare: func(ctx context.Context, _ *admintest.Fake, objs *admintest.Objects) context.Context {
				objs.BreakAfter(keyB, 1)

				return ctx
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeFailed},
			wantLive:     []string{memberJunk}, wantWarn: true,
		},
		{
			name: "a failed listing",
			prepare: func(ctx context.Context, _ *admintest.Fake, objs *admintest.Objects) context.Context {
				objs.FailHeads(1)

				return ctx
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeFailed},
			wantLive:     []string{memberJunk}, wantWarn: true,
		},
		{
			name: "a failed read of the fingerprint",
			prepare: func(ctx context.Context, store *admintest.Fake, _ *admintest.Objects) context.Context {
				store.Fail("GET", 1)

				return ctx
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeFailed},
			wantLive:     []string{memberJunk}, wantWarn: true,
		},
		{
			name: "a cancel during the import stops before the swap",
			prepare: func(ctx context.Context, _ *admintest.Fake, objs *admintest.Objects) context.Context {
				stop, cancel := context.WithCancel(ctx)

				objs.OnGet(func(key string) {
					if key == keyB {
						cancel()
					}
				})

				return stop
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeStopped},
			wantLive:     []string{memberJunk}, wantLog: "the command is stopping",
		},
		{
			name: "a lost reply of the swap still records the fingerprint once",
			prepare: func(ctx context.Context, store *admintest.Fake, _ *admintest.Objects) context.Context {
				store.LoseReply("SWAP", 1, false)

				return ctx
			},
			wantOutcomes: []segmentadmin.Outcome{segmentadmin.OutcomeChanged, segmentadmin.OutcomeUnchanged},
			wantLive:     []string{"a1", "b1"}, wantSwaps: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, objs := admintest.New(), admintest.NewObjects(1)
			_, err := store.SAdd(t.Context(), liveKey, []string{memberJunk}, 0)
			require.NoError(t, err)

			objs.Put(keyA, []byte("a1\n"), false)
			objs.Put(keyB, []byte("b1\n"), false)

			ctx := t.Context()
			if tt.prepare != nil {
				ctx = tt.prepare(ctx, store, objs)
			}

			var logs bytes.Buffer

			opts := &segmentadmin.SyncOptions{Log: slog.New(slog.NewTextHandler(&logs, nil))}

			got := runSyncRounds(ctx, t, store, objs, opts, len(tt.wantOutcomes), tt.between)

			assert.Equal(t, tt.wantOutcomes, got)
			assert.Equal(t, tt.wantLive, store.Members(liveKey))
			assert.Equal(t, tt.wantSwaps, countOf(store.Calls(), "SWAP"))
			assert.Equal(t, tt.wantWarn, strings.Contains(logs.String(), "level=WARN"))
			assert.Equal(t, len(tt.wantOutcomes), strings.Count(logs.String(), "segment sync round"))
			assert.Equal(t, len(tt.wantOutcomes), strings.Count(logs.String(), "component=segmentsync"),
				"each line of a round carries the component of the sync")

			// the logger of the options is not changed: its own lines carry no component
			opts.Log.Info("service line")
			assert.True(t, strings.HasSuffix(strings.TrimSpace(logs.String()), `msg="service line"`))
			assert.Contains(t, logs.String(), tt.wantLog)
			assert.NotContains(t, logs.String(), "a1")
		})
	}
}

// TestSync_backoff checks the pauses of the loop: the interval, doubled for each failure in a row up to a cap, and the
// interval again after a good round.
func TestSync_backoff(t *testing.T) {
	t.Parallel()

	store, objs := admintest.New(), admintest.NewObjects(1)
	objs.Put(keyA, []byte("a1\n"), false)
	objs.BreakAfter(keyA, 1)

	ctx, cancel := context.WithCancel(t.Context())

	var delays []time.Duration

	opts := &segmentadmin.SyncOptions{
		Interval: time.Minute,
		Wait: func(ctx context.Context, delay time.Duration) error {
			delays = append(delays, delay)

			switch len(delays) {
			case 7:
				objs.BreakAfter(keyA, 1<<20) // the source recovers
			case 9:
				cancel()
			}

			return ctx.Err()
		},
	}

	require.NoError(t, segmentadmin.Sync(ctx, store, vipTarget(), syncSource(objs), opts))

	m := time.Minute
	assert.Equal(t, []time.Duration{m, 2 * m, 4 * m, 8 * m, 16 * m, 16 * m, 16 * m, m, m}, delays)
	assert.Equal(t, []string{"a1"}, store.Members(liveKey))
}

func TestSync_intervalBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		name         string
		interval     time.Duration
		wantAllDelay time.Duration
	}{
		{name: "48 hours", interval: 48 * time.Hour, wantErr: segmentadmin.ErrBadOptions},
		{name: "under a second", interval: time.Millisecond, wantErr: segmentadmin.ErrBadOptions},
		{name: "a negative interval", interval: -time.Minute, wantErr: segmentadmin.ErrBadOptions},
		{name: "24 hours: the pause never grows past it", interval: 24 * time.Hour, wantAllDelay: 24 * time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, objs := admintest.New(), admintest.NewObjects(1)
			objs.Put(keyA, []byte("a1\n"), false)
			objs.BreakAfter(keyA, 1)

			ctx, cancel := context.WithCancel(t.Context())

			var delays []time.Duration

			opts := &segmentadmin.SyncOptions{
				Interval: tt.interval,
				Wait: func(ctx context.Context, delay time.Duration) error {
					delays = append(delays, delay)

					if len(delays) == 40 {
						cancel()
					}

					return ctx.Err()
				},
			}

			err := segmentadmin.Sync(ctx, store, vipTarget(), syncSource(objs), opts)

			require.ErrorIs(t, err, tt.wantErr)

			if tt.wantErr != nil {
				assert.Empty(t, delays)

				return
			}

			require.Len(t, delays, 40)

			for _, delay := range delays {
				assert.Equal(t, tt.wantAllDelay, delay)
			}
		})
	}
}

func TestObjectSource_noETag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ref  segmentadmin.ObjectRef
	}{
		{name: "an object", ref: segmentadmin.ObjectRef{Bucket: bucket, Key: keyA}},
		{name: "a prefix", ref: segmentadmin.ObjectRef{Bucket: bucket, Key: dirMember, Prefix: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			objs := admintest.NewObjects(0)
			objs.Put(keyA, []byte("a1\n"), false)
			objs.WithoutETag(keyA)

			_, err := segmentadmin.NewObjectSource(objs, tt.ref, 0).Fingerprint(t.Context())

			require.ErrorIs(t, err, segmentadmin.ErrNoETag)
			assert.Contains(t, err.Error(), keyA)
			assert.NotContains(t, objs.Calls(), "GET "+keyA, "no read is made without an ETag to hold it to")
		})
	}
}

// TestBump_isUnique: two bumps under a frozen clock write different values, each the time and 16 hex characters.
func TestBump_isUnique(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	pattern := regexp.MustCompile(`^\d{4}-\d\d-\d\dT[\d:.]+Z\.[0-9a-f]{16}$`)

	seen := make([]string, 0, 2)

	for range 2 {
		rep := &segmentadmin.Report{}
		require.NoError(t, segmentadmin.Bump(t.Context(), store, vipTarget(), rep))
		assert.Regexp(t, pattern, rep.Version)

		got, _, err := store.Value(t.Context(), versionKey)
		require.NoError(t, err)
		assert.Equal(t, rep.Version, got)

		seen = append(seen, got)
	}

	assert.NotEqual(t, seen[0], seen[1])
}

func TestStat_showsTheImportLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		hold          bool
		wantHeld      bool
		wantLockedFor time.Duration
	}{
		{name: "no import runs"},
		{name: "a lock is held", hold: true, wantHeld: true, wantLockedFor: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			if tt.hold {
				held, err := store.Lock(t.Context(), lockKey, otherToken, time.Hour)
				require.NoError(t, err)
				require.True(t, held)
			}

			stats, err := segmentadmin.Stat(t.Context(), store, vipTarget(), 0)

			require.NoError(t, err)
			assert.Equal(t, tt.wantHeld, stats.LockHeld)
			assert.Equal(t, tt.wantLockedFor, stats.LockTTL)
		})
	}
}

// TestEdit_bumpPauses checks the pauses between the tries of the version bump: 100 ms, then 200 ms, and no pause after
// the last try.
func TestEdit_bumpPauses(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	store.FailFrom("SET", 1)

	var delays []time.Duration

	wait := func(_ context.Context, delay time.Duration) error {
		delays = append(delays, delay)

		return nil
	}

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Edit(t.Context(), store, vipTarget(), reader, false, segmentadmin.EditOptions{Wait: wait})
	require.ErrorIs(t, err, segmentadmin.ErrNotBumped)

	assert.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, delays)
}

// opLock is the operation of the lock in the fake store.
const opLock = "LOCK"

// TestImport_retryPauses checks the whole sequence of pauses of each step that is tried three times when its reply may
// be lost (the lock, a staged batch, the bump of the version): 100 ms, then 200 ms, and none after the last try.
func TestImport_retryPauses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		failOp  string
	}{
		{name: "the lock", failOp: opLock},
		{name: "a staged batch", failOp: "SADD"},
		{name: "the bump of the version", failOp: "SET", wantErr: segmentadmin.ErrNotBumped},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			store.FailFrom(tt.failOp, 1)

			var delays []time.Duration

			wait := func(_ context.Context, delay time.Duration) error {
				delays = append(delays, delay)

				return nil
			}

			reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
			require.NoError(t, err)

			_, err = segmentadmin.Import(
				t.Context(), store, vipTarget(), reader, segmentadmin.ImportOptions{Token: runToken, Wait: wait})

			require.ErrorIs(t, err, admintest.ErrInjected)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}

			assert.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, delays)
		})
	}
}

var errApply = errors.New("apply failed")

// TestSyncRound_apply: a round with an Apply takes the place of the import for a changed source, and its report and
// error are the round's.
func TestSyncRound_apply(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		applyErr    error
		wantOutcome segmentadmin.Outcome
		wantAdded   int64
	}{
		{name: "an applied source is a changed round", wantOutcome: segmentadmin.OutcomeChanged, wantAdded: 7},
		{
			name: "another run holding the lock is a skipped round", applyErr: segmentadmin.ErrImportRunning,
			wantOutcome: segmentadmin.OutcomeSkipped, wantAdded: 7,
		},
		{
			name: "a failure is a failed round", applyErr: errApply, wantOutcome: segmentadmin.OutcomeFailed,
			wantErr: errApply, wantAdded: 7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, objs := admintest.New(), admintest.NewObjects(1)
			objs.Put(keyA, []byte("a1\n"), false)

			var fingerprint string

			opts := &segmentadmin.SyncOptions{
				Apply: func(_ context.Context, src segmentadmin.Source, fp string) (*segmentadmin.Report, error) {
					fingerprint = fp

					rec, err := src.Next()
					require.NoError(t, err)
					assert.Equal(t, "a1", rec.ID)

					return &segmentadmin.Report{Added: 7}, tt.applyErr
				},
			}

			round := segmentadmin.SyncRound(t.Context(), store, vipTarget(), syncSource(objs), opts)

			assert.Equal(t, tt.wantOutcome, round.Outcome)
			assert.Equal(t, tt.wantAdded, round.Report.Added)
			assert.NotEmpty(t, fingerprint)
			require.ErrorIs(t, round.Err, tt.wantErr)
			assert.Empty(t, store.Members(liveKey), "the import did not run")
		})
	}
}

// TestSyncRound_stamp: a stored fingerprint skips the round only when it carries the version that the metadata has now
// and the metadata holds no pending mark; a metadata key of another type never skips (the import reports it).
func TestSyncRound_stamp(t *testing.T) {
	t.Parallel()

	const (
		metaKey  = "semaphore:segment:{vip}:meta"
		layoutOf = "set"
	)

	tests := []struct {
		prepare     func(t *testing.T, store *admintest.Fake, fingerprint string)
		name        string
		wantOutcome segmentadmin.Outcome
	}{
		{
			name: "the stamp of the current version",
			prepare: func(t *testing.T, store *admintest.Fake, source string) {
				t.Helper()

				version, err := store.WriteMeta(
					t.Context(),
					admintest.Unguarded(), metaKey,
					&segmentadmin.MetaWrite{UpdatedAt: "x", Layout: layoutOf},
				)
				require.NoError(t, err)
				store.Put(sourceKey, segmentadmin.FingerprintStamp(version, source))
			},
			wantOutcome: segmentadmin.OutcomeUnchanged,
		},
		{
			name: "the stamp of an older version",
			prepare: func(t *testing.T, store *admintest.Fake, source string) {
				t.Helper()

				store.Put(sourceKey, segmentadmin.FingerprintStamp(1, source))

				_, err := store.WriteMeta(
					t.Context(),
					admintest.Unguarded(), metaKey,
					&segmentadmin.MetaWrite{UpdatedAt: "x", Layout: layoutOf},
				)
				require.NoError(t, err)
				_, err = store.WriteMeta(
					t.Context(),
					admintest.Unguarded(), metaKey,
					&segmentadmin.MetaWrite{UpdatedAt: "x", Layout: layoutOf},
				)
				require.NoError(t, err)
			},
			wantOutcome: segmentadmin.OutcomeChanged,
		},
		{
			name: "the stamp of the current version with a pending mark",
			prepare: func(t *testing.T, store *admintest.Fake, source string) {
				t.Helper()

				version, err := store.WriteMeta(
					t.Context(),
					admintest.Unguarded(), metaKey,
					&segmentadmin.MetaWrite{UpdatedAt: "x", Layout: layoutOf},
				)
				require.NoError(t, err)
				store.Put(sourceKey, segmentadmin.FingerprintStamp(version, source))

				_, err = store.SetPending(t.Context(), admintest.Unguarded(), metaKey, "dead")
				require.NoError(t, err)
			},
			wantOutcome: segmentadmin.OutcomeChanged,
		},
		{
			name: "a hash that has only a pending mark has no version",
			prepare: func(t *testing.T, store *admintest.Fake, source string) {
				t.Helper()

				store.Put(sourceKey, segmentadmin.FingerprintStamp(0, source))

				_, err := store.SetPending(t.Context(), admintest.Unguarded(), metaKey, "dead")
				require.NoError(t, err)
			},
			wantOutcome: segmentadmin.OutcomeChanged,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, objs := admintest.New(), admintest.NewObjects(1)
			objs.Put(keyA, []byte("a1\n"), false)

			fingerprint, err := syncSource(objs).Fingerprint(t.Context())
			require.NoError(t, err)

			tt.prepare(t, store, fingerprint)

			target := vipTarget()
			target.MetaKey = metaKey

			opts := &segmentadmin.SyncOptions{
				Apply: func(context.Context, segmentadmin.Source, string) (*segmentadmin.Report, error) {
					return &segmentadmin.Report{}, nil
				},
			}

			round := segmentadmin.SyncRound(t.Context(), store, target, syncSource(objs), opts)
			require.NoError(t, round.Err)
			assert.Equal(t, tt.wantOutcome, round.Outcome)
		})
	}
}

// TestSyncRound_metaKeyOfAnotherType: a metadata key that holds a string stops the default round (no import runs, the
// error is the round's) and leaves the round of a callback to the callback, which reports it with its own text.
func TestSyncRound_metaKeyOfAnotherType(t *testing.T) {
	t.Parallel()

	const metaKey = "semaphore:segment:{vip}:meta"

	tests := []struct {
		name        string
		wantOutcome segmentadmin.Outcome
		withApply   bool
		wantWrong   bool
	}{
		{name: "the default import", wantOutcome: segmentadmin.OutcomeFailed, wantWrong: true},
		{name: "a callback", withApply: true, wantOutcome: segmentadmin.OutcomeChanged},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, objs := admintest.New(), admintest.NewObjects(1)
			objs.Put(keyA, []byte("a1\n"), false)
			store.Put(metaKey, "not a hash")

			target := vipTarget()
			target.MetaKey = metaKey

			opts := &segmentadmin.SyncOptions{}
			if tt.withApply {
				opts.Apply = func(context.Context, segmentadmin.Source, string) (*segmentadmin.Report, error) {
					return &segmentadmin.Report{}, nil
				}
			}

			round := segmentadmin.SyncRound(t.Context(), store, target, syncSource(objs), opts)
			assert.Equal(t, tt.wantOutcome, round.Outcome)
			assert.Equal(t, tt.wantWrong, errors.Is(round.Err, segmentadmin.ErrWrongType))
			assert.Empty(t, store.Members(liveKey), "no import ran")
		})
	}
}
