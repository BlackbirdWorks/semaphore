package segmentadmin_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const (
	opSADD       = "SADD"
	opSET        = "SET"
	opUnlink     = "UNLINK"
	opGET        = "GET"
	opSWAP       = "SWAP"
	opSREM       = "SREM"
	inputAB      = "a\nb\n"
	inputABC     = "a\nb\nc\n"
	liveKey      = "semaphore:segment:{vip}"
	versionKey   = "semaphore:segment:vip:version"
	runToken     = "t1"
	tmpKey       = liveKey + ":import:" + runToken + ":new"
	oldKey       = liveKey + ":import:" + runToken + ":old"
	lockKey      = liveKey + ":import:lock"
	committedKey = liveKey + ":import:committed"
	sourceKey    = liveKey + ":import:source"
	lastKey      = liveKey + ":import:last"
	otherTmp     = liveKey + ":import:other:new"
	deadTmp      = liveKey + ":import:dead:new"
	otherToken   = "other"
	memberJunk   = "junk"
	memberTheirs = "theirs"
)

var errAfterLock = errors.New("the step of the caller failed")

// genSource is an input of n ids, "id-<i>", one for each line. It calls onLine(i) when it starts line i, and
// onLine(n+1) when the input ends.
type genSource struct {
	onLine func(line int)
	rest   []byte
	n      int
	i      int
	ended  bool
}

// importCase is one row of TestImport.
type importCase struct {
	afterFn        func(store *admintest.Fake)
	hook           func(store *admintest.Fake, line int)
	lockedBy       string
	lose           string
	afterOp        string
	normalize      resolver.Normalization
	layout         redissegment.Layout
	failOp         string
	input          string
	name           string
	wantErrs       []error
	wantOrder      []string
	wantKeys       []string
	wantLive       []string
	preload        []string
	opts           segmentadmin.ImportOptions
	wantRejected   segmentadmin.Rejections
	failNth        int
	wantBumps      int
	failFrom       int
	wantAdded      int64
	loseNth        int
	wantSADDCalls  int
	generate       int
	wantRead       int64
	maxID          int
	wantDuplicates int64
	cancelLine     int
	loseAlways     bool
	afterCancel    bool
	foreignRun     bool
	wantDupUnknown bool
	leftover       bool
	noVersionKey   bool
	noUnlink       bool
	wantSwapped    bool
	wantFellBack   bool
}

// gate is an input that tells when it started and waits to be released.
type gate struct {
	started chan struct{}
	release chan struct{}
	done    bool
}

// startedReader tells when the first read of its source begins.
type startedReader struct {
	src     io.Reader
	started chan struct{}
	once    sync.Once
}

func vipTarget() *segmentadmin.Target {
	return &segmentadmin.Target{Name: "vip", Key: liveKey, VersionKey: versionKey}
}

func (g *genSource) Read(buf []byte) (int, error) {
	if len(g.rest) == 0 {
		if g.i >= g.n {
			if !g.ended && g.onLine != nil {
				g.onLine(g.n + 1)
			}

			g.ended = true

			return 0, io.EOF
		}

		g.i++
		if g.onLine != nil {
			g.onLine(g.i)
		}

		g.rest = []byte(fmt.Sprintf("id-%d\n", g.i))
	}

	copied := copy(buf, g.rest)
	g.rest = g.rest[copied:]

	return copied, nil
}

// arrange sets the keys, the failures and the hooks of a row on the store.
func (tt *importCase) arrange(ctx context.Context, store *admintest.Fake, cancel context.CancelFunc) {
	if tt.leftover {
		store.Put(lastKey, deadTmp)
		_, _ = store.Seed(ctx, deadTmp, []string{memberJunk}, 0)
	}

	if tt.lockedBy != "" {
		store.Put(lockKey, tt.lockedBy)
	}

	if tt.noUnlink {
		store.WithoutUnlink()
	}

	if tt.failOp != "" && tt.failFrom > 0 {
		store.FailFrom(tt.failOp, tt.failFrom)
	} else if tt.failOp != "" {
		store.Fail(tt.failOp, tt.failNth)
	}

	if tt.lose != "" {
		store.LoseReply(tt.lose, tt.loseNth, tt.loseAlways)
	}

	if tt.foreignRun {
		store.Put(lastKey, otherTmp)
		_, _ = store.Seed(ctx, otherTmp, []string{memberTheirs}, 0)
	}

	if tt.afterOp != "" {
		store.AfterCall(tt.afterOp, func() {
			if tt.afterCancel {
				cancel()
			}

			if tt.afterFn != nil {
				tt.afterFn(store)
			}
		})
	}
}

// prepare builds the store, the target and the input of a row.
func (tt *importCase) prepare(
	ctx context.Context, t *testing.T, cancel context.CancelFunc,
) (*admintest.Fake, *segmentadmin.Target, *segmentadmin.Reader) {
	t.Helper()

	store := admintest.New()
	if len(tt.preload) > 0 {
		_, err := store.Seed(ctx, liveKey, tt.preload, 0)
		require.NoError(t, err)
	}

	tt.arrange(ctx, store, cancel)

	var src io.Reader = strings.NewReader(tt.input)

	if tt.generate > 0 {
		src = &genSource{n: tt.generate, onLine: func(line int) {
			if line == tt.cancelLine {
				cancel()
			}

			if tt.hook != nil {
				tt.hook(store, line)
			}
		}}
	}

	reader, err := segmentadmin.NewReader(src, segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	target := vipTarget()
	target.Normalize, target.MaxIDBytes, target.Layout = tt.normalize, tt.maxID, tt.layout

	if tt.noVersionKey {
		target.VersionKey = ""
	}

	return store, target, reader
}

func importCases1() []importCase {
	live := []string{liveKey}

	return []importCase{
		{
			name:        "a lost reply of the lock is sent again: the lock is the run's",
			input:       "a\n",
			lose:        "LOCK",
			loseNth:     1,
			wantLive:    []string{"a"},
			wantKeys:    []string{liveKey, versionKey},
			wantRead:    1,
			wantAdded:   1,
			wantSwapped: true,
			wantBumps:   1,
		},
		{
			name: "no answer to the lock: the lock that may have been taken is released by token", input: "a\n",
			lose: "LOCK", loseNth: 1, loseAlways: true, preload: []string{"x"},
			wantErrs: []error{admintest.ErrLostReply}, wantLive: []string{"x"}, wantKeys: live,
		},
		{
			name: "a starting run never removes the temporary key of a run that holds the lock", input: "a\n",
			foreignRun: true, lockedBy: otherToken, preload: []string{"x"},
			wantErrs: []error{segmentadmin.ErrImportRunning}, wantLive: []string{"x"},
			wantKeys: []string{liveKey, lockKey, lastKey, otherTmp},
		},
		{
			name: "a run stopped right after the swap still bumps the version, once", input: "a\n",
			afterOp: opSWAP, afterCancel: true, preload: []string{"x"}, wantLive: []string{"a"},
			wantKeys: []string{liveKey, versionKey}, wantRead: 1, wantAdded: 1, wantSwapped: true, wantBumps: 1,
		},
		{
			name:  "a swap whose reply is lost is reported swapped though the lock was taken before the retry",
			input: "a\n", lose: opSWAP, loseNth: 1, preload: []string{"x"}, afterOp: opSWAP,
			afterFn: func(store *admintest.Fake) { store.Put(lockKey, otherToken) }, wantLive: []string{"a"},
			wantKeys: []string{liveKey, versionKey, lockKey, lastKey}, wantRead: 1, wantAdded: 1, wantSwapped: true,
			wantBumps: 1,
		},
		{
			name: "the old set is removed when a lost batch reply left the count at zero", input: "a\n",
			lose: opSADD, loseNth: 1, preload: []string{"x"}, wantLive: []string{"a"},
			wantKeys: []string{liveKey, versionKey}, wantRead: 1, wantSwapped: true, wantDupUnknown: true,
			wantDuplicates: 1, wantBumps: 1,
		},
		{
			name:  "a lost reply of a batch is sent again and the swap still happens",
			input: inputABC,
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			lose:           opSADD,
			loseNth:        2,
			preload:        []string{"x"},
			wantLive:       []string{"a", "b", "c"},
			wantKeys:       []string{liveKey, versionKey},
			wantRead:       3,
			wantAdded:      2,
			wantDuplicates: 1,
			wantSwapped:    true,
			wantBumps:      1,
			wantDupUnknown: true,
		},
		{
			name:  "a lost reply of the swap is answered already swapped, and the version is bumped once",
			input: "a\nb\n", lose: opSWAP, loseNth: 1, preload: []string{"x"}, wantLive: []string{"a", "b"},
			wantKeys: []string{liveKey, versionKey}, wantRead: 2, wantAdded: 2, wantSwapped: true, wantBumps: 1,
		},
		{
			name: "no answer from the swap leaves the state unknown, with no bump", input: "a\n",
			lose: opSWAP, loseNth: 1, loseAlways: true, preload: []string{"x"},
			wantErrs: []error{segmentadmin.ErrSwapUnknown, admintest.ErrLostReply}, wantLive: []string{"a"},
			wantKeys: []string{liveKey, oldKey}, wantRead: 1, wantAdded: 1,
		},
		{
			name:     "a temporary key that lost members is never swapped in",
			generate: 3,
			preload:  []string{"x"},
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantErrs: []error{segmentadmin.ErrIncomplete},
			hook: func(store *admintest.Fake, line int) {
				if line == 4 {
					_, _ = store.Unseed(context.Background(), tmpKey, []string{"id-1"})
				}
			},
			wantLive:  []string{"x"},
			wantKeys:  live,
			wantRead:  3,
			wantAdded: 3,
		},
		{
			name: "replaces the old set", input: "a\nb\na\n", preload: []string{"old1", "old2"},
			wantLive: []string{"a", "b"}, wantKeys: []string{liveKey, versionKey}, wantRead: 3, wantAdded: 2,
			wantDuplicates: 1, wantSwapped: true,
			wantOrder: []string{"SWAP " + liveKey, "SET " + versionKey, "UNLINK " + oldKey},
		},
	}
}

func importCases2() []importCase {
	long := strings.Repeat("x", 9)
	live := []string{liveKey}

	return []importCase{
		{
			name: "normalises as the relay does", input: " A \nb\n", normalize: resolver.NormalizeTrimLower,
			wantLive: []string{"a", "b"}, wantKeys: []string{liveKey, versionKey}, wantRead: 2, wantAdded: 2,
			wantSwapped: true,
		},
		{
			name:         "counts what it rejects",
			input:        "ok\n\n" + long + "\n\xff\nct\x01l\n",
			normalize:    resolver.NormalizeTrimLower,
			maxID:        5,
			wantLive:     []string{"ok"},
			wantKeys:     []string{liveKey, versionKey},
			wantRead:     5,
			wantAdded:    1,
			wantSwapped:  true,
			wantRejected: segmentadmin.Rejections{Empty: 1, TooLong: 1, Invalid: 2},
		},
		{
			name:  "batches",
			input: "1\n2\n3\n4\n5\n",
			opts: segmentadmin.ImportOptions{
				BatchSize:   2,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantLive:      []string{"1", "2", "3", "4", "5"},
			wantKeys:      []string{liveKey, versionKey},
			wantRead:      5,
			wantAdded:     5,
			wantSwapped:   true,
			wantSADDCalls: 3,
		},
		{
			name: "no version key", input: "a\n", noVersionKey: true, wantLive: []string{"a"},
			wantKeys: live, wantRead: 1, wantAdded: 1, wantSwapped: true,
		},
		{
			name: "an empty input is refused", input: "\n \n", preload: []string{"x"},
			wantErrs: []error{segmentadmin.ErrEmptyInput}, wantLive: []string{"x"}, wantKeys: live, wantRead: 2,
			wantRejected: segmentadmin.Rejections{Empty: 2},
		},
		{
			name:    "an empty input is allowed on request",
			input:   "",
			preload: []string{"x"},
			opts: segmentadmin.ImportOptions{
				AllowEmpty:  true,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				Held:        false,
				DryRun:      false,
			},
			wantKeys:    []string{versionKey},
			wantSwapped: true,
		},
		{
			name:    "a dry run writes nothing",
			input:   "a\n\nb\n",
			preload: []string{"x"},
			opts: segmentadmin.ImportOptions{
				DryRun:      true,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
			},
			wantLive:     []string{"x"},
			wantKeys:     live,
			wantRead:     3,
			wantRejected: segmentadmin.Rejections{Empty: 1},
		},
		{
			name:  "a dry run refuses an empty input",
			input: "",
			opts: segmentadmin.ImportOptions{
				DryRun:      true,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
			},
			wantErrs: []error{segmentadmin.ErrEmptyInput},
		},
		{
			name: "the keys layout is refused", input: "a\n", layout: redissegment.LayoutKeys,
			wantErrs: []error{segmentadmin.ErrKeysLayout},
		},
		{
			name: "a failed batch leaves the live set", input: "a\n", preload: []string{"x"}, failOp: opSADD,
			failFrom: 1, wantErrs: []error{admintest.ErrInjected}, wantLive: []string{"x"}, wantKeys: live,
			wantRead: 1, wantDupUnknown: true,
		},
		{
			name:    "a failed second batch removes the temporary key",
			input:   "a\nb\nc\nd\n",
			preload: []string{"x"},
			opts: segmentadmin.ImportOptions{
				BatchSize:   2,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			failOp:         opSADD,
			failFrom:       2,
			wantErrs:       []error{admintest.ErrInjected},
			wantLive:       []string{"x"},
			wantKeys:       live,
			wantRead:       4,
			wantAdded:      2,
			wantDupUnknown: true,
		},
	}
}

func importCases3() []importCase {
	live := []string{liveKey}

	return []importCase{
		{
			name:      "a failed swap leaves the live set",
			input:     "a\n",
			preload:   []string{"x"},
			failOp:    opSWAP,
			failFrom:  1,
			wantErrs:  []error{admintest.ErrInjected},
			wantLive:  []string{"x"},
			wantKeys:  live,
			wantRead:  1,
			wantAdded: 1,
		},
		{
			name: "a failed version bump is reported after the swap", input: "a\n", preload: []string{"x"},
			failOp: opSET, failFrom: 1,
			wantErrs: []error{admintest.ErrInjected, segmentadmin.ErrSwapped, segmentadmin.ErrNotBumped},
			wantLive: []string{"a"}, wantKeys: []string{liveKey, oldKey}, wantRead: 1, wantAdded: 1, wantSwapped: true,
		},
		{
			name: "a failed removal of the old set is reported", input: "a\n", preload: []string{"x"},
			failOp: opUnlink, failNth: 1, wantErrs: []error{admintest.ErrInjected, segmentadmin.ErrSwapped},
			wantLive: []string{"a"}, wantKeys: []string{liveKey, oldKey, versionKey}, wantRead: 1, wantAdded: 1,
			wantSwapped: true,
		},
		{
			name:       "a cancelled run leaves the live set",
			preload:    []string{"x"},
			generate:   5,
			cancelLine: 3,
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantErrs:  []error{context.Canceled},
			wantLive:  []string{"x"},
			wantKeys:  live,
			wantRead:  3,
			wantAdded: 2,
		},
		{
			name: "the temporary key of a dead run is removed by its recorded name", input: "a\n", leftover: true,
			wantLive: []string{"a"}, wantKeys: []string{liveKey, versionKey}, wantRead: 1, wantAdded: 1,
			wantSwapped: true,
		},
		{
			name: "a server without UNLINK gets DEL", input: "a\n", noUnlink: true, wantLive: []string{"a"},
			wantKeys: []string{liveKey, versionKey}, wantRead: 1, wantAdded: 1, wantSwapped: true, wantFellBack: true,
		},
		{
			name: "a second import fails at once and leaves the lock of the first", input: "a\n",
			preload: []string{"x"}, lockedBy: otherToken, wantErrs: []error{segmentadmin.ErrImportRunning},
			wantLive: []string{"x"}, wantKeys: []string{liveKey, lockKey},
		},
		{
			name:     "a temporary key that expires between batches is never swapped in",
			generate: 4,
			preload:  []string{"x"},
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantErrs: []error{segmentadmin.ErrTempGone},
			hook: func(store *admintest.Fake, line int) {
				if line == 3 {
					store.Delete(tmpKey)
				}
			},
			wantLive:  []string{"x"},
			wantKeys:  live,
			wantRead:  3,
			wantAdded: 2,
		},
		{
			name:     "a temporary key deleted before the swap never moves the live set",
			generate: 2,
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			preload:  []string{"x"},
			wantErrs: []error{segmentadmin.ErrTempGone},
			hook: func(store *admintest.Fake, line int) {
				if line == 3 {
					store.Delete(tmpKey)
				}
			},
			wantLive:  []string{"x"},
			wantKeys:  live,
			wantRead:  2,
			wantAdded: 2,
		},
		{
			name:     "a run whose lock was taken over does not swap and leaves the other run's keys",
			generate: 3,
			preload: []string{
				"x",
			},
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantErrs: []error{segmentadmin.ErrLockLost},
			hook: func(store *admintest.Fake, line int) {
				if line == 2 {
					store.Put(lockKey, otherToken)
					_, _ = store.Seed(context.Background(), otherTmp, []string{memberTheirs}, 0)
				}
			},
			wantLive:  []string{"x"},
			wantKeys:  []string{liveKey, lockKey, lastKey, otherTmp},
			wantRead:  2,
			wantAdded: 1,
		},
		{
			name:     "a lock taken over just before the swap is not swapped over",
			generate: 2,
			preload:  []string{"x"},
			opts: segmentadmin.ImportOptions{
				BatchSize:   1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantErrs: []error{segmentadmin.ErrLockLost},
			hook: func(store *admintest.Fake, line int) {
				if line == 3 {
					store.Put(lockKey, otherToken)
				}
			},
			wantLive:  []string{"x"},
			wantKeys:  []string{liveKey, lockKey, lastKey},
			wantRead:  2,
			wantAdded: 2,
		},
	}
}

func importCases() []importCase {
	return slices.Concat(importCases1(), importCases2(), importCases3())
}

func TestImport(t *testing.T) {
	t.Parallel()

	for _, tt := range importCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(segmentstest.WithInstantWaits(t.Context()))
			defer cancel()

			tt.opts.Token = runToken
			store, target, reader := tt.prepare(ctx, t, cancel)
			calls := len(store.Calls())

			rep, err := segmentadmin.Import(ctx, store, target, reader, &tt.opts)

			for _, want := range tt.wantErrs {
				require.ErrorIs(t, err, want)
			}

			if len(tt.wantErrs) == 0 {
				require.NoError(t, err)
			}

			if tt.layout == redissegment.LayoutKeys {
				assert.Nil(t, rep)
				assert.Len(t, store.Calls(), calls, "the keys layout is refused before any command")

				return
			}

			assert.Equal(t, tt.wantRead, rep.Read)
			assert.Equal(t, tt.wantAdded, rep.Added)
			assert.Equal(t, tt.wantDuplicates, rep.Duplicates)
			assert.Equal(t, tt.wantRejected, rep.Rejected)
			assert.Equal(t, tt.wantSwapped, rep.Swapped)
			assert.Equal(t, tt.wantDupUnknown, rep.DuplicatesUnknown)
			assert.Equal(t, tt.wantFellBack, rep.FellBackToDel)
			assert.Equal(t, nonNil(slices.Sorted(slices.Values(tt.wantKeys))), nonNil(store.Keys()))
			assert.Equal(t, tt.wantLive, nonNil(store.Members(liveKey)))

			if tt.wantBumps > 0 {
				assert.Equal(t, tt.wantBumps, countCalls(store.Calls(), "SET "+versionKey))
			}

			if tt.wantSADDCalls > 0 {
				assert.Equal(t, tt.wantSADDCalls, countCalls(store.Calls(), "SADD "+tmpKey))
			}

			if len(tt.wantOrder) > 0 {
				assert.Equal(t, tt.wantOrder, filterCalls(store.Calls(), tt.wantOrder))
			}
		})
	}
}

func nonNil(in []string) []string {
	if len(in) == 0 {
		return nil
	}

	return in
}

func countCalls(calls []string, want string) int {
	return len(slices.DeleteFunc(slices.Clone(calls), func(call string) bool { return call != want }))
}

// filterCalls keeps the calls named in want, in the order they were made.
func filterCalls(calls, want []string) []string {
	var out []string

	for _, call := range calls {
		if slices.Contains(want, call) {
			out = append(out, call)
		}
	}

	return out
}

func TestImport_badOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts segmentadmin.ImportOptions
	}{
		{
			name: "batch too big",
			opts: segmentadmin.ImportOptions{
				BatchSize:   segmentadmin.MaxBatchSize + 1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		},
		{
			name: "negative batch",
			opts: segmentadmin.ImportOptions{
				BatchSize:   -1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		},
		{
			name: "negative ttl",
			opts: segmentadmin.ImportOptions{
				TempTTL:     -1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		},
		{
			name: "ttl under a second",
			opts: segmentadmin.ImportOptions{
				TempTTL:     500 * time.Millisecond,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		},
		{
			name: "negative lock ttl",
			opts: segmentadmin.ImportOptions{
				LockTTL:     -1,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		},
		{
			name: "lock ttl under a second",
			opts: segmentadmin.ImportOptions{
				LockTTL:     500 * time.Millisecond,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
			require.NoError(t, err)

			_, err = segmentadmin.Import(t.Context(), admintest.New(), vipTarget(), reader, &tt.opts)
			require.ErrorIs(t, err, segmentadmin.ErrBadOptions)
		})
	}
}

func TestImport_noSlotTag(t *testing.T) {
	t.Parallel()

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		admintest.New(),
		&segmentadmin.Target{Key: "{}x"},
		reader,
		&segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.ErrorIs(t, err, segmentadmin.ErrNoSlotTag)
}

func TestImport_oldSetExpires(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	_, err := store.Seed(t.Context(), liveKey, []string{"x"}, 0)
	require.NoError(t, err)

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	store.Fail(opUnlink, 1) // the removal of the old set fails: it stays, with the ttl that bounds its life

	opts := segmentadmin.ImportOptions{
		TempTTL:     90 * time.Second,
		Token:       runToken,
		AfterLock:   nil,
		Fingerprint: "",
		BatchSize:   0,
		LockTTL:     0,
		AllowEmpty:  false,
		Held:        false,
		DryRun:      false,
	}
	_, err = segmentadmin.Import(t.Context(), store, vipTarget(), reader, &opts)
	require.ErrorIs(t, err, segmentadmin.ErrSwapped)

	assert.Equal(t, 90*time.Second, store.TTLOf(oldKey))
	assert.Zero(t, store.TTLOf(liveKey), "the live set does not inherit the expiry of the temporary key")
}

func (g *gate) Read(buf []byte) (int, error) {
	if g.done {
		return 0, io.EOF
	}

	g.done = true
	close(g.started)
	<-g.release

	return copy(buf, "winner-1\nwinner-2\n"), nil
}

func TestImport_concurrent(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	first := &gate{started: make(chan struct{}), release: make(chan struct{})}

	type outcome struct {
		err error
	}

	done := make(chan outcome, 1)

	go func() {
		reader, err2 := segmentadmin.NewReader(first, segmentadmin.ReaderOptions{})
		assert.NoError(t, err2)

		_, err := segmentadmin.Import(
			t.Context(),
			store,
			vipTarget(),
			reader,
			&segmentadmin.ImportOptions{
				Token:       "first",
				AfterLock:   nil,
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		)
		done <- outcome{err: err}
	}()

	var once sync.Once

	releaseFirst := func() { once.Do(func() { close(first.release) }) }
	t.Cleanup(releaseFirst) // the first import is never left blocked, whatever the assertions find

	select {
	case <-first.started:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the first import did not start reading")
	}

	reader, err := segmentadmin.NewReader(strings.NewReader("loser-1\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       "second",
			AfterLock:   nil,
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.ErrorIs(t, err, segmentadmin.ErrImportRunning)

	releaseFirst()

	require.NoError(t, (<-done).err)
	assert.Equal(t, []string{"winner-1", "winner-2"}, store.Members(liveKey))
}

func TestImport_blockedInput(t *testing.T) {
	t.Parallel()

	pipeReader, pipeWriter := io.Pipe()

	t.Cleanup(func() { require.NoError(t, pipeWriter.Close()) })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	store := admintest.New()

	input := &startedReader{src: pipeReader, started: make(chan struct{})}

	reader, err := segmentadmin.NewReader(segmentadmin.WithContext(ctx, input), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	result := make(chan error, 1)

	go func() {
		_, importErr := segmentadmin.Import(
			ctx,
			store,
			vipTarget(),
			reader,
			&segmentadmin.ImportOptions{
				Token:       runToken,
				AfterLock:   nil,
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		)
		result <- importErr
	}()

	select {
	case <-input.started: // the read that blocks has begun
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the import did not start reading its input")
	}

	cancel()

	select {
	case got := <-result:
		require.ErrorIs(t, got, context.Canceled)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the import did not stop with its context")
	}

	assert.Empty(t, store.Keys(), "the lock and the temporary key are gone")
}

func (r *startedReader) Read(buf []byte) (int, error) {
	r.once.Do(func() { close(r.started) })

	n, err := r.src.Read(buf)
	if err != nil {
		return n, fmt.Errorf("read: %w", err)
	}

	return n, nil
}

// TestImport_lostReply applies a script on the server and drops its reply, for each client and its retry paths: the
// set is replaced and the version is bumped exactly once, whichever call lost its reply.
func TestImport_lostReply(t *testing.T) {
	t.Parallel()

	valkeyStore := func(t *testing.T, addr string) segmentadmin.Store {
		t.Helper()

		client, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{addr}, ForceSingleClient: true, DisableCache: true,
		})
		require.NoError(t, err)

		return valkeyadmin.New(client)
	}
	redisStore := func(retries int) func(*testing.T, string) segmentadmin.Store {
		return func(_ *testing.T, addr string) segmentadmin.Store {
			return redisadmin.New(redis.NewClient(&redis.Options{Addr: addr, MaxRetries: retries}))
		}
	}

	tests := []struct {
		store func(t *testing.T, addr string) segmentadmin.Store
		name  string
		eval  int
	}{
		{name: "valkey-go, batch", store: valkeyStore, eval: 3},
		{name: "valkey-go, lock", store: valkeyStore, eval: 1},
		{name: "go-redis without its retries, lock", store: redisStore(-1), eval: 1},
		{name: "valkey-go, swap", store: valkeyStore, eval: 4},
		{name: "go-redis without its retries, batch", store: redisStore(-1), eval: 3},
		{name: "go-redis without its retries, swap", store: redisStore(-1), eval: 4},
		{name: "go-redis with its retries, batch", store: redisStore(3), eval: 3},
		{name: "go-redis with its retries, swap", store: redisStore(3), eval: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			store := tt.store(t, srv.Addr())
			t.Cleanup(store.Close)

			_, err := srv.Seed(t.Context(), liveKey, []string{"old"}, 0)
			require.NoError(t, err)

			srv.DropReplyOfEval(tt.eval)

			reader, err := segmentadmin.NewReader(strings.NewReader("a\nb\n"), segmentadmin.ReaderOptions{})
			require.NoError(t, err)

			opts := segmentadmin.ImportOptions{
				Token:       runToken,
				AfterLock:   nil,
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			}
			_, err = segmentadmin.Import(segmentstest.WithInstantWaits(t.Context()), store, vipTarget(), reader, &opts)
			require.NoError(t, err)

			card, err := store.SCard(t.Context(), liveKey)
			require.NoError(t, err)
			assert.Equal(t, int64(2), card, "the live set is the new one")
			assert.Equal(t, 1, srv.Writes(versionKey), "the version is bumped exactly once")

			member, _, err := store.Value(t.Context(), versionKey)
			require.NoError(t, err)
			assert.NotEmpty(t, member)
		})
	}
}

// TestImport_afterLock: the step of the caller runs once, with the lock held, before the input is read; an error of it
// ends the run with nothing changed, as it is; a dry run and a run that is refused the lock never run it.
func TestImport_afterLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		stepErr      error
		wantErr      error
		name         string
		lockedBy     string
		wantHeldInIt []bool
		wantMembers  []string
		opts         segmentadmin.ImportOptions
		wantRuns     int
		wantSwapped  bool
	}{
		{
			name: "the lock is held when the step runs", wantRuns: 1, wantSwapped: true,
			wantHeldInIt: []bool{true}, wantMembers: []string{"a"},
		},
		{
			name: "an error of the step ends the run before any write", stepErr: errAfterLock, wantErr: errAfterLock,
			wantRuns: 1, wantHeldInIt: []bool{true},
		},
		{
			name: "a dry run runs no step",
			opts: segmentadmin.ImportOptions{
				DryRun:      true,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
			},
		},
		{
			name: "another run holds the lock", lockedBy: otherToken, wantErr: segmentadmin.ErrImportRunning,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			if tt.lockedBy != "" {
				store.Put(lockKey, tt.lockedBy)
			}

			var (
				runs int
				held []bool
			)

			tt.opts.Token = runToken
			tt.opts.AfterLock = func(ctx context.Context, _ string) error {
				runs++

				holder, found, err := store.Value(context.WithoutCancel(ctx), lockKey)
				require.NoError(t, err)

				held = append(held, found && holder == runToken)

				return tt.stepErr
			}

			reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
			require.NoError(t, err)

			ctx := segmentstest.WithInstantWaits(t.Context())

			rep, err := segmentadmin.Import(ctx, store, vipTarget(), reader, &tt.opts)
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			assert.Equal(t, tt.wantRuns, runs)
			assert.Equal(t, tt.wantHeldInIt, held)
			assert.Equal(t, tt.wantSwapped, rep.Swapped)
			assert.Equal(t, tt.wantMembers, nonNil(store.Members(liveKey)))
		})
	}
}
