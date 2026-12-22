package keysync_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	fileJSON      = "f.json"
	bodyA         = `{"a":{"v":1}}`
	ghostVal      = `{"v":9}`
	valB          = `{"v":2}`
	valOne        = `{"v":1}`
	keyA          = "p:a"
	keyB          = "p:b"
	bodyAB        = `{"a":{"v":1},"b":{"v":2}}`
	otherFileJSON = "other.json"
)

const (
	keyGhost  = "p:ghost"
	valGhost  = `{"v":7}`
	bodyGhost = `{"a":{"v":1},"b":{"v":2},"ghost":{"v":7}}`
	pendCap   = 256
)

var errSource = errors.New("the source failed")

// fakeSource is a store of keys with a sorted set.
type fakeSource struct {
	// probeErrs fails the probe with the number given (from 1), whatever probeErr says.
	probeErrs map[int]error
	// outside are members of the set that are no flags of the prefix.
	outside map[string]int64
	// onScan runs just before the keys are listed or read (a writer between the probe and the keys).
	onScan func(f *fakeSource)
	// onProbe runs after the probe with the number given (from 1) answered.
	onProbe    func(n int)
	probeErr   error
	scanErr    error
	valuesErr  error
	values     map[string]string
	scores     map[string]int64
	asked      []string
	valueCalls int
	probes     int
	scans      int
	storeNow   int64
	mu         sync.Mutex
	// replica makes the probe say that the node is not a primary.
	replica bool
}

func (f *fakeSource) Probe(ctx context.Context, _ string, since int64) (keysync.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	err := ctx.Err()
	if err != nil {
		return keysync.Snapshot{}, errors.Join(err)
	}

	f.probes++

	failure := f.probeErrs[f.probes]
	if failure != nil {
		return keysync.Snapshot{}, failure
	}

	if f.probeErr != nil {
		return keysync.Snapshot{}, f.probeErr
	}

	snap := keysync.Snapshot{Count: len(f.scores) + len(f.outside), StoreNow: f.storeNow, Primary: !f.replica}

	for key, score := range f.outside {
		snap.Members = append(snap.Members, keysync.Member{Key: key, Score: score})
	}

	for key, score := range f.scores {
		if since == keysync.AllScores || score >= since {
			snap.Members = append(snap.Members, keysync.Member{Key: key, Score: score})
		}
	}

	if f.onProbe != nil {
		f.onProbe(f.probes)
	}

	return snap, nil
}

func (f *fakeSource) Scan(context.Context, string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.scans++

	if f.onScan != nil {
		f.onScan(f)
	}

	keys := make([]string, 0, len(f.values)+1)
	for key := range f.values {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	return append(keys, keysync.SetKey("p:")), f.scanErr
}

func (f *fakeSource) Values(
	_ context.Context, keys []string, _ int64, visit func(key string, value []byte) error,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.onScan != nil {
		f.onScan(f)
	}

	if f.valuesErr != nil {
		return f.valuesErr
	}

	f.asked = append(f.asked, keys...)

	if len(keys) > 0 {
		f.valueCalls++
	}

	for _, key := range keys {
		value, ok := f.values[key]
		if !ok {
			continue
		}

		err := visit(key, []byte(value))
		if err != nil {
			return err
		}
	}

	return nil
}

func newFake() *fakeSource {
	return &fakeSource{
		values: map[string]string{keyA: valOne, keyB: valB},
		scores: map[string]int64{keyA: 1000, keyB: 1000}, storeNow: 1_000_000,
	}
}

func get(t *testing.T, reader *keysync.Reader, etag string, limit int64) (objectstore.Object, error) {
	t.Helper()

	got, err := reader.Get(t.Context(), objectstore.GetRequest{Key: fileJSON, ETag: etag, Limit: limit}, "p:")
	if err != nil {
		return got, errors.Join(err)
	}

	return got, nil
}

func TestReader_Get(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		arrange   func(f *fakeSource)
		name      string
		wantBody  string
		limit     int64
		wantDelta int
	}{
		{
			name: "a set: the second pass is a delta", arrange: func(*fakeSource) {}, limit: 1 << 20,
			wantBody: bodyAB, wantDelta: 1,
		},
		{
			name: "no set: every pass reads in full", arrange: func(f *fakeSource) { f.scores = nil }, limit: 1 << 20,
			wantBody: bodyAB,
		},
		{
			name:     "a set that is refused",
			arrange:  func(f *fakeSource) { f.probeErr = keysync.ErrRefused },
			limit:    1 << 20,
			wantBody: bodyAB,
		},
		{
			name:    "a probe that fails",
			arrange: func(f *fakeSource) { f.probeErr = errSource },
			limit:   1 << 20,
			wantErr: errSource,
		},
		{
			name:    "a scan that fails",
			arrange: func(f *fakeSource) { f.scores, f.scanErr = nil, errSource },
			limit:   1 << 20,
			wantErr: errSource,
		},
		{
			name:    "a drift scan that fails, with a set",
			arrange: func(f *fakeSource) { f.scanErr = errSource },
			limit:   1 << 20,
			wantErr: errSource,
		},
		{
			name:    "values that fail",
			arrange: func(f *fakeSource) { f.valuesErr = errSource },
			limit:   1 << 20,
			wantErr: errSource,
		},
		{
			name:     "a key of the set that holds a string",
			arrange:  func(f *fakeSource) { f.probeErr = keysync.ErrWrongType },
			limit:    1 << 20,
			wantBody: bodyAB,
		},
		{
			name: "a value is compacted", arrange: func(f *fakeSource) { f.values[keyB] = "{ \"v\": 2 }" },
			limit: 1 << 20, wantBody: bodyAB, wantDelta: 1,
		},
		{
			name:    "the second probe of a full read fails",
			arrange: func(f *fakeSource) { f.probeErrs = map[int]error{2: errSource} },
			limit:   1 << 20,
			wantErr: errSource,
		},
		{
			name: "a value that is no JSON is left out", arrange: func(f *fakeSource) { f.values[keyB] = "{" },
			limit: 1 << 20, wantBody: bodyA, wantDelta: 1,
		},
		{name: "a file over the limit", arrange: func(*fakeSource) {}, limit: 3, wantErr: objectstore.ErrTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			tt.arrange(src)

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			got, err := get(t, reader, "", tt.limit)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, tt.wantBody, string(got.Bytes))

			_, err = get(t, reader, got.ETag, tt.limit)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			stats := reader.Stats()
			require.Len(t, stats, 1)
			assert.Equal(t, tt.wantDelta, stats[0].Stats.DeltaPasses)
		})
	}
}

func TestReader_Retain(t *testing.T) {
	t.Parallel()

	reader, err := keysync.NewReader("test", newFake(), deltaset.Config{})
	require.NoError(t, err)

	_, err = get(t, reader, "", 1<<20)
	require.NoError(t, err)
	require.Len(t, reader.Stats(), 1)

	reader.Retain([]string{otherFileJSON})
	assert.Empty(t, reader.Stats(), "the state of a file that left is dropped")

	reader.Retain([]string{"f.json"})

	got, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(got.Bytes), "{"))
}

func TestNewReader(t *testing.T) {
	t.Parallel()

	_, err := keysync.NewReader("test", newFake(), deltaset.Config{Overlap: -1})
	require.Error(t, err)
}

func TestReader_Delta(t *testing.T) {
	t.Parallel()

	src := newFake()
	src.outside = map[string]int64{"q:other": 500}

	reader, err := keysync.NewReader("test", src, deltaset.Config{})
	require.NoError(t, err)

	_, err = get(t, reader, "", 1<<20)
	require.NoError(t, err)

	src.asked = nil

	_, err = get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.Empty(t, src.asked, "an old member that the reader holds is not read again")

	src.values["p:new"], src.scores["p:new"] = `{"v":3}`, 200
	src.values[keyB], src.scores[keyB] = `{"v":22}`, 2000
	src.values["p:recent"], src.scores["p:recent"] = `{"v":4}`, src.storeNow-1000

	got, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":22},"new":{"v":3},"recent":{"v":4}}`, string(got.Bytes))
	assert.ElementsMatch(t, []string{"p:new", keyB, "p:recent"}, src.asked,
		"a new member, a moved one and a recent one; not the old one, not a member outside the prefix")

	src.asked = nil

	_, err = get(t, reader, got.ETag, 1<<20)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, []string{"p:recent"}, src.asked, "a member within the overlap is read at every pass")
}

func TestReader_Race(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange func(f *fakeSource)
		name    string
	}{
		{name: "a member added", arrange: func(f *fakeSource) {
			f.values["p:c"], f.scores["p:c"] = `{"v":3}`, 2000
		}},
		{name: "a score moved", arrange: func(f *fakeSource) { f.scores[keyA] = 3000 }},
		{name: "the set is gone", arrange: func(f *fakeSource) { f.scores = nil }},
		{name: "the set is refused", arrange: func(f *fakeSource) {
			f.probeErrs = map[int]error{2: keysync.ErrRefused}
		}},
		{name: "the set is of another kind", arrange: func(f *fakeSource) {
			f.probeErrs = map[int]error{2: keysync.ErrWrongType}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			src.onScan = func(f *fakeSource) {
				f.onScan = nil
				tt.arrange(f)
			}

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			stats := reader.Stats()[0].Stats
			assert.False(t, stats.Unreconciled, "the count of a read that a writer raced is not recorded")
			assert.Zero(t, stats.CountOffset)
			assert.True(t, stats.CountMissing)
		})
	}
}

func TestReader_Backstop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		timing    deltaset.Config
		wantEvery time.Duration
	}{
		{name: "the default", wantEvery: 10 * time.Minute},
		{name: "the one of the config", timing: deltaset.Config{BackstopEvery: time.Hour}, wantEvery: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var elapsed atomic.Int64

			tt.timing.Elapsed = func() time.Duration { return time.Duration(elapsed.Load()) }

			reader, err := keysync.NewReader("test", newFake(), tt.timing)
			require.NoError(t, err)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			elapsed.Store(int64(tt.wantEvery - time.Second))

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)
			assert.Equal(t, 1, reader.Stats()[0].Stats.FullPasses, "not before the interval")

			elapsed.Store(int64(tt.wantEvery))

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)
			assert.Equal(t, 2, reader.Stats()[0].Stats.FullPasses, "the full read at the interval")
		})
	}
}

// A flag whose member is listed before its key is written (the writer sets the member first) shows as a member with no
// key: that read is read again, until the keys agree, the difference is the same as in the read before (the state of
// the store, not a race) or the attempts are used. A difference that is left is recorded as the offset of the count,
// but is not trusted (see TestReader_TransientDifferenceThenDelete).
func TestReader_MemberBeforeItsKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// ghost is the member with no key that the set holds in the attempt number given (from 1); "" holds none.
		ghost           func(attempt int) string
		name            string
		wantOffset      int
		wantProbes      int
		wantRereads     int
		wantUnreconcile bool
	}{
		{
			name: "the key is written at the second read",
			ghost: func(attempt int) string {
				if attempt == 1 {
					return "ghost"
				}

				return ""
			},
			wantProbes: 4, wantRereads: 1,
		},
		{
			name: "another one at each read, none at the third",
			ghost: func(attempt int) string {
				return [...]string{"", "ghost1", "ghost2", ""}[attempt]
			},
			wantProbes: 6, wantRereads: 2,
		},
		{
			name: "another one at each read, still there at the last",
			ghost: func(attempt int) string {
				return [...]string{"", "ghost1", "ghost2", "ghost3"}[attempt]
			},
			wantOffset: 1, wantUnreconcile: true, wantProbes: 6, wantRereads: 2,
		},
		{
			name:       "the same one at the second read is the state of the store: no third read",
			ghost:      func(int) string { return "ghost" },
			wantOffset: 1, wantUnreconcile: true, wantProbes: 4, wantRereads: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			arrange := func(held *fakeSource, attempt int) {
				for _, key := range []string{"p:ghost", "p:ghost1", "p:ghost2", "p:ghost3"} {
					delete(held.scores, key)
				}

				if name := tt.ghost(min(attempt, 3)); name != "" {
					held.scores["p:"+name] = 1000
				}
			}

			arrange(src, 1)

			// the set of the next attempt is made after the second probe of the one before
			src.onProbe = func(n int) {
				if n%2 == 0 {
					arrange(src, n/2+1)
				}
			}

			got, err := get(t, reader, "", 1<<20)
			require.NoError(t, err)

			stats := reader.Stats()[0].Stats

			assert.JSONEq(t, bodyAB, string(got.Bytes), "a member with no key is no flag")
			assert.Equal(t, tt.wantOffset, stats.CountOffset)
			assert.Equal(t, tt.wantUnreconcile, stats.Unreconciled)
			assert.Equal(t, tt.wantProbes, src.probes)
			assert.Equal(t, tt.wantRereads, stats.FullRereads)
			assert.Equal(t, 1, stats.FullPasses)
		})
	}
}

// A disagreement that outlives every attempt and ends later (a slow delete, a half landed write) is no change of the
// store: the offset is recorded, and its coming and going start no spacing, so a real delete next is seen at once.
func TestReader_TransientDifferenceThenDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantBody   string
		ghost      bool
		wantSpaced bool
	}{
		{name: "no disagreement", wantBody: bodyA},
		{name: "a disagreement that outlives the attempts", ghost: true, wantBody: bodyA},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var elapsed atomic.Int64

			src := newFake()
			reader, err := keysync.NewReader("test", src, deltaset.Config{
				Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
			})
			require.NoError(t, err)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			// the next full read (the backstop) finds a member with no key at every attempt
			elapsed.Store(int64(10 * time.Minute))

			if tt.ghost {
				src.scores["p:ghost"] = 1000
			}

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			// the writer's key lands, or its member goes: they agree again
			delete(src.scores, "p:ghost")

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			// a real delete
			delete(src.values, keyB)
			delete(src.scores, keyB)

			got, err := get(t, reader, "", 1<<20)
			require.NoError(t, err)

			stats := reader.Stats()[0].Stats

			assert.JSONEq(t, tt.wantBody, string(got.Bytes), "the delete is seen at the pass that follows it")
			assert.Equal(t, tt.wantSpaced, stats.Spaced)
			assert.Zero(t, stats.PersistentMismatches, "a disagreement that ended is no change of the offset")
			assert.Zero(t, stats.SuppressedMismatches)
			assert.Zero(t, stats.CountOffset)
		})
	}
}

// A disagreement that is the state of the store (a member whose key is gone) costs
// what it cost before the second read existed: the same probes at each pass as a store that agrees, and one read
// again in all.
func TestReader_LastingDifference(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange     func(f *fakeSource)
		name        string
		wantOffset  int
		wantRereads int
	}{
		{name: "the keys and the members agree", arrange: func(*fakeSource) {}},
		{
			name:        "a key with no member",
			arrange:     func(f *fakeSource) { f.values["p:ghost"] = ghostVal },
			wantOffset:  -1,
			wantRereads: 1,
		},
		{
			name:        "a member whose key is gone",
			arrange:     func(f *fakeSource) { f.scores["p:gone"] = 1000 },
			wantOffset:  1,
			wantRereads: 1,
		},
	}

	probesPerPass := func(t *testing.T, arrange func(f *fakeSource)) (int, deltaset.Stats) {
		t.Helper()

		var elapsed atomic.Int64

		src := newFake()
		arrange(src)

		reader, err := keysync.NewReader("test", src, deltaset.Config{
			Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
		})
		require.NoError(t, err)

		// every pass is a backstop full read, so the rows are compared read for read
		step := func() int {
			before := src.probes

			elapsed.Add(int64(10 * time.Minute))

			_, getErr := get(t, reader, "", 1<<20)
			require.NoError(t, getErr)

			return src.probes - before
		}

		step() // the first read may read again; the passes after it are the ones compared

		perPass := step()
		assert.Equal(t, perPass, step(), "the cost of a pass does not change")
		assert.Equal(t, perPass, step())

		return perPass, reader.Stats()[0].Stats
	}

	base, _ := probesPerPass(t, func(*fakeSource) {})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			perPass, stats := probesPerPass(t, tt.arrange)
			assert.Equal(t, base, perPass, "the probes of a pass are those of a store that agrees")
			assert.Equal(t, 2, perPass)
			assert.Equal(t, tt.wantOffset, stats.CountOffset)
			assert.Equal(t, tt.wantRereads, stats.FullRereads)
			assert.Zero(t, stats.PersistentMismatches)
			assert.False(t, stats.Spaced)
		})
	}
}

// Failures between the attempts: a failing set read ends the pass with its error and applies nothing; a set that is
// refused then is read as a file with no set; a cancelled context ends the loop.
func TestReader_AttemptsThatFail(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange      func(f *fakeSource, cancel context.CancelFunc)
		wantErr      error
		name         string
		wantBody     string
		wantProbes   int
		wantFull     int
		wantRereads  int
		wantNoCount  bool
		wantNoOffset bool
	}{
		{
			name: "the set read of the second attempt fails",
			arrange: func(f *fakeSource, _ context.CancelFunc) {
				f.probeErrs = map[int]error{3: errSource}
			},
			wantErr: errSource, wantProbes: 3,
		},
		{
			name: "the set read of the second attempt is refused",
			arrange: func(f *fakeSource, _ context.CancelFunc) {
				f.probeErrs = map[int]error{3: keysync.ErrRefused}
			},
			wantBody: bodyAB, wantProbes: 3, wantFull: 1, wantRereads: 1, wantNoCount: true,
		},
		{
			name: "the context ends between the attempts",
			arrange: func(f *fakeSource, cancel context.CancelFunc) {
				f.onProbe = func(n int) {
					if n == 2 {
						cancel()
					}
				}
			},
			wantErr: context.Canceled, wantProbes: 2,
		},
		{
			name: "the set changed during the second attempt",
			arrange: func(f *fakeSource, _ context.CancelFunc) {
				// the first attempt lists the keys and reads them (calls 1 and 2), the second one reads them (call 3)
				calls := 0
				f.onScan = func(held *fakeSource) {
					calls++
					if calls == 3 {
						held.scores[keyA] = 3000
					}
				}
			},
			wantBody: bodyAB, wantProbes: 4, wantFull: 1, wantRereads: 1, wantNoCount: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			src.scores["p:ghost"] = 1000

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			tt.arrange(src, cancel)

			got, err := reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")

			stats := reader.Stats()[0].Stats

			assert.Equal(t, tt.wantProbes, src.probes)
			assert.Equal(t, tt.wantFull, stats.FullPasses)
			assert.Equal(t, tt.wantRereads, stats.FullRereads)
			assert.Equal(t, tt.wantNoCount, stats.CountMissing)
			assert.Zero(t, stats.CountOffset, "the count of a read that did not hold is no offset")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, got.Bytes, "nothing is served from a half read")

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, tt.wantBody, string(got.Bytes))
		})
	}
}

// A full read that reads again says so at debug level, with how many keys disagreed and no name.
func TestReader_RereadIsLogged(t *testing.T) {
	t.Parallel()

	src := newFake()
	src.scores["p:secretname"] = 1000

	reader, err := keysync.NewReader("test", src, deltaset.Config{})
	require.NoError(t, err)

	var logged bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))

	_, err = reader.Get(logctx.With(t.Context(), logger), objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
	require.NoError(t, err)

	assert.Contains(t, logged.String(), "a full read went over the file again")
	assert.Contains(t, logged.String(), "attempts=2")
	assert.Contains(t, logged.String(), "disagreeing=1")
	assert.NotContains(t, logged.String(), "secretname")
}

// TestReader_FullReadUsesTheIndex: a prefix with a sorted set reads the members at every full read and lists the keys
// of the prefix by a drift scan at the first read and then once for each hour, whatever else the database holds; a
// prefix with no set is found by a scan at every read.
func TestReader_FullReadUsesTheIndex(t *testing.T) {
	t.Parallel()

	const flags, unlisted = 200, 50

	tests := []struct {
		arrange func(f *fakeSource)
		name    string
		// steps are the times (elapsed, in minutes) of the full reads after the first one.
		steps         []int
		wantScans     int
		wantLastAsked int
	}{
		{
			name: "with the set: the second read", arrange: func(*fakeSource) {},
			steps: []int{10}, wantScans: 1, wantLastAsked: flags + unlisted,
		},
		{
			name: "with the set: a full read every 10 minutes for 59 minutes", arrange: func(*fakeSource) {},
			steps: []int{10, 20, 30, 40, 50, 59}, wantScans: 1, wantLastAsked: flags + unlisted,
		},
		{
			name: "with the set: the hour is over", arrange: func(*fakeSource) {},
			steps: []int{10, 20, 30, 40, 50, 60}, wantScans: 2, wantLastAsked: flags + unlisted,
		},
		{
			name: "with the set: three hours", arrange: func(*fakeSource) {},
			steps: threeHours(), wantScans: 4, wantLastAsked: flags + unlisted,
		},
		{
			name:    "without the set: a scan at every read",
			arrange: func(f *fakeSource) { f.scores = nil },
			steps:   []int{10, 20}, wantScans: 3, wantLastAsked: flags + unlisted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var elapsed atomic.Int64

			src := &fakeSource{values: map[string]string{}, scores: map[string]int64{}, storeNow: 1_000_000}

			for i := range flags {
				key := "p:flag" + strconv.Itoa(i)
				src.values[key], src.scores[key] = valOne, 1000
			}

			for i := range unlisted {
				src.values["p:unlisted"+strconv.Itoa(i)] = `{"v":2}`
			}

			tt.arrange(src)

			reader, err := keysync.NewReader("test", src, deltaset.Config{
				Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
			})
			require.NoError(t, err)

			_, err = get(t, reader, "", 1<<24)
			require.NoError(t, err)

			for _, minutes := range tt.steps {
				elapsed.Store(int64(time.Duration(minutes) * time.Minute))

				src.asked = nil

				_, err = get(t, reader, "", 1<<24)
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantScans, src.scans)
			assert.Len(t, src.asked, tt.wantLastAsked)
		})
	}
}

// A key that the scan of a prefix without a usable set finds is not lost when the set comes back before the next drift
// scan: the scan of the unusable read replaces what the drift scan remembered.
func TestReader_KeysFoundWhileTheSetIsUnusable(t *testing.T) {
	t.Parallel()

	var elapsed atomic.Int64

	src := newFake()
	delete(src.scores, keyB) // the set lists a only, and the key b does not exist yet
	delete(src.values, keyB)

	reader, err := keysync.NewReader("test", src, deltaset.Config{
		Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
	})
	require.NoError(t, err)

	first, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.JSONEq(t, bodyA, string(first.Bytes), "the first drift scan found nothing unlisted")

	src.values[keyB] = valB
	src.probeErr = keysync.ErrWrongType

	elapsed.Store(int64(10 * time.Minute))

	during, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.JSONEq(t, bodyAB, string(during.Bytes), "the scan of a prefix with no usable set finds b")

	src.probeErr = nil

	elapsed.Store(int64(20 * time.Minute))

	after, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.JSONEq(t, bodyAB, string(after.Bytes), "b is still served when the set is back, before the next drift scan")
}

// threeHours is a full read every 10 minutes for 3 hours, in minutes.
func threeHours() []int {
	steps := make([]int, 0, 18)
	for minutes := 10; minutes <= 180; minutes += 10 {
		steps = append(steps, minutes)
	}

	return steps
}

// TestReader_MembersWithoutAnUpdateTime: a member with a score of 0 or less has no update time; the file is then
// read in full, with one warning, and one line when every member has a time again.
func TestReader_MembersWithoutAnUpdateTime(t *testing.T) {
	t.Parallel()

	src := newFake()
	src.scores[keyA] = 0

	reader, err := keysync.NewReader("test", src, deltaset.Config{})
	require.NoError(t, err)

	var logged bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logged, nil)))

	for range 3 {
		_, err = reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
		require.NoError(t, err)
	}

	assert.Equal(t, 1, strings.Count(logged.String(), "have no member"), "once, not at every pass")

	src.scores[keyA] = 1000

	_, err = reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
	require.NoError(t, err)

	assert.Equal(t, 1, strings.Count(logged.String(), "every key has a member in the sorted set again"))
}

// A replica that has not yet received what the primary wrote answers an older state, and a read of it is a read: the
// next polls must still find every flag once the replica has caught up, because the sync mark comes from the update
// times of the items that were read, never from the clock of the relay or of the replica.
func TestReader_LaggingReplicaCatchesUp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lagged   func(f *fakeSource)
		name     string
		wantLag  string
		wantBody string
	}{
		{
			name:    "an empty replica: no keys and no set",
			lagged:  func(f *fakeSource) { f.values, f.scores = map[string]string{}, nil },
			wantLag: `{}`, wantBody: bodyAB,
		},
		{
			name:    "a replica that has the set and one key",
			lagged:  func(f *fakeSource) { delete(f.values, keyB) },
			wantLag: bodyA, wantBody: bodyAB,
		},
		{
			name: "a replica that has the old definition of a flag",
			lagged: func(f *fakeSource) {
				f.values[keyB] = valOne
				f.scores[keyB] = 500
			},
			wantLag: `{"a":{"v":1},"b":{"v":1}}`, wantBody: bodyAB,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			caughtUp := newFake()

			tt.lagged(src)

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			first, err := get(t, reader, "", 1<<20)
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantLag, string(first.Bytes), "what the lagging replica holds is served")

			// a poll of the replica that has not moved
			_, err = get(t, reader, first.ETag, 1<<20)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			src.mu.Lock()
			src.values, src.scores = caughtUp.values, caughtUp.scores
			src.mu.Unlock()

			second, err := get(t, reader, first.ETag, 1<<20)
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantBody, string(second.Bytes), "the next poll after the catch-up serves every flag")
		})
	}
}

// The role of the node that answers the probe tells the reader whether a full read may be older than what it holds: a
// read of a primary that lacks the newest flag is a deletion and applies at once; the same read of a replica is held
// back (the flag may not have arrived), and a read of a primary ends that.
func TestReader_Get_RoleOfTheNode(t *testing.T) {
	t.Parallel()

	type step struct {
		wantBody string
		replica  bool
	}

	tests := []struct {
		name        string
		steps       []step
		wantStale   int
		wantLagging bool
	}{
		{
			name:  "the newest flag deleted on a primary is gone at the next pass",
			steps: []step{{wantBody: bodyAB}, {wantBody: bodyA}},
		},
		{
			name:      "the same read from a replica is held back",
			steps:     []step{{wantBody: bodyAB}, {replica: true, wantBody: bodyAB}},
			wantStale: 1, wantLagging: true,
		},
		{
			name:      "then a primary applies the deletion and ends the episode",
			steps:     []step{{wantBody: bodyAB}, {replica: true, wantBody: bodyAB}, {wantBody: bodyA}},
			wantStale: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			src.scores[keyB] = 2000

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			etag := ""

			for i, one := range tt.steps {
				if i > 0 {
					src.mu.Lock()
					src.replica = one.replica
					delete(src.values, keyB)
					delete(src.scores, keyB)
					src.mu.Unlock()
				}

				got, getErr := get(t, reader, etag, 1<<20)
				if i == 0 || one.wantBody != tt.steps[i-1].wantBody {
					require.NoError(t, getErr)
					assert.JSONEq(t, one.wantBody, string(got.Bytes))

					etag = got.ETag
				} else {
					require.ErrorIs(t, getErr, objectstore.ErrNotModified)
				}
			}

			stats := reader.Stats()[0].Stats
			assert.Equal(t, tt.wantStale, stats.StaleFullReads)
			assert.Equal(t, tt.wantLagging, stats.Lagging)
		})
	}
}

// A member that a replicated store delivers before its key keeps its old score when the key lands later. The sync mark
// has moved on by then (another flag changed), so the delta no longer lists the member; the reader follows the members
// whose key was missing until they appear (before: until the next full read, 10 minutes by default).
func TestReader_MemberWithAnOldScoreBeforeItsKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// idle is the number of passes (each moves the mark) before the key lands; -1 never.
		idle int
		// remove makes the writer remove the member while it waits.
		remove    bool
		wantGhost bool
	}{
		{name: "the key lands at the next pass", idle: 0, wantGhost: true},
		{name: "the key lands after five passes", idle: 5, wantGhost: true},
		{name: "the key never lands", idle: -1},
		{name: "the member is removed while it waits", idle: 2, remove: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			src.scores[keyGhost] = 1000

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			pass := func(n int) {
				// a flag changes far past the overlap of the ghost: the mark moves on
				src.mu.Lock()
				src.storeNow += 10_000_000
				src.scores[keyA] = src.storeNow - 1000
				src.values[keyA] = `{"v":` + strconv.Itoa(10+n) + `}`
				src.mu.Unlock()

				_, getErr := get(t, reader, "", 1<<20)
				require.NoError(t, getErr)
			}

			for n := range max(tt.idle, 3) {
				pass(n)
			}

			src.mu.Lock()
			if tt.remove {
				delete(src.scores, keyGhost)
			}

			if tt.idle >= 0 && !tt.remove {
				src.values[keyGhost] = valGhost
			}

			src.mu.Unlock()

			pass(99)

			got, err := get(t, reader, "", 1<<20)
			require.NoError(t, err)
			assert.Equal(t, tt.wantGhost, strings.Contains(string(got.Bytes), `"ghost"`))
		})
	}
}

// A writer that lists keys it never writes fills the list of waiting members: it stops at its cap, and a delta reads
// no more than the cap in extra keys.
func TestReader_PendingMembersAreBounded(t *testing.T) {
	t.Parallel()

	src := newFake()
	for i := range 2*pendCap + 5 {
		src.scores["p:ghost"+strconv.Itoa(i)] = int64(1000 + i)
	}

	var logs bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

	reader, err := keysync.NewReader("test", src, deltaset.Config{})
	require.NoError(t, err)

	_, err = reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
	require.NoError(t, err)

	for range 2 {
		// the first delta moves the sync mark past the ghosts, the second is the one that counts
		src.mu.Lock()
		src.asked = nil
		src.storeNow += 10_000_000
		src.scores[keyA] = src.storeNow - 1000
		src.mu.Unlock()

		_, err = reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
		require.NoError(t, err)
	}

	src.mu.Lock()
	defer src.mu.Unlock()

	assert.Len(t, src.asked, pendCap+1, "the cap of waiting members and the changed flag")
	assert.Contains(t, logs.String(), "wait for a key")
	assert.NotContains(t, logs.String(), "ghost")
}

// move is a pass of the writer that changes one flag far past the overlap: the sync mark moves on, and the flag that
// moved it is the one key that every delta reads (the delta reaches from the mark less the overlap).
func move(src *fakeSource) {
	src.mu.Lock()
	defer src.mu.Unlock()

	src.storeNow += 10_000_000
	src.scores[keyA] = src.storeNow - 1000
	src.asked, src.valueCalls = nil, 0
}

// What a pass costs while members wait for their key: their keys go in the one batch of the delta (no batch of their
// own, so no round trip more than a delta without them), up to the cap, and the cost is the one of a delta without
// waiting members as soon as the keys land.
func TestReader_PendingMembersCostNoExtraBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		waiting  int
		landed   bool
		wantKeys int
	}{
		{name: "nothing waits", wantKeys: 1},
		{name: "one waits", waiting: 1, wantKeys: 2},
		{name: "the cap waits", waiting: pendCap, wantKeys: pendCap + 1},
		{name: "more than the cap wait", waiting: pendCap + 44, wantKeys: pendCap + 1},
		{name: "the keys landed", waiting: pendCap, landed: true, wantKeys: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			for i := range tt.waiting {
				src.scores["p:ghost"+strconv.Itoa(i)] = int64(1000 + i)
			}

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			// the first delta moves the mark past the waiting members, the second is the one measured
			move(src)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			if tt.landed {
				src.mu.Lock()
				for key := range src.scores {
					src.values[key] = valGhost
				}
				src.mu.Unlock()

				// the delta that reads them
				move(src)

				_, err = get(t, reader, "", 1<<20)
				require.NoError(t, err)
			}

			move(src)

			_, err = get(t, reader, "", 1<<20)
			require.NoError(t, err)

			src.mu.Lock()
			defer src.mu.Unlock()

			assert.Len(t, src.asked, tt.wantKeys)
			assert.Equal(t, 1, src.valueCalls)
		})
	}
}

// A member whose key never lands is followed for a backstop interval, not for ever: after that the keys are read only
// by the full reads, and a key that lands later is served by the next one.
func TestReader_PendingMemberAgesOut(t *testing.T) {
	t.Parallel()

	var elapsed atomic.Int64

	src := newFake()
	src.scores[keyGhost] = 1000

	reader, err := keysync.NewReader("test", src, deltaset.Config{
		Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
	})
	require.NoError(t, err)

	_, err = get(t, reader, "", 1<<20)
	require.NoError(t, err)

	pass := func(at time.Duration) {
		elapsed.Store(int64(at))
		move(src)

		_, passErr := get(t, reader, "", 1<<20)
		require.NoError(t, passErr)
	}

	pass(time.Minute)
	assert.ElementsMatch(t, []string{keyA, keyGhost}, src.asked, "the waiting member is read with the changed flag")

	// a full read is due: it lists the member again, and the list keeps when it was first seen
	pass(11 * time.Minute)
	pass(12 * time.Minute)
	assert.Equal(t, []string{keyA}, src.asked, "the member waited for a backstop interval: no delta reads it")

	src.mu.Lock()
	src.values[keyGhost] = valGhost
	src.mu.Unlock()

	pass(13 * time.Minute)

	got, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.NotContains(t, string(got.Bytes), `"ghost"`, "only the next full read finds it")

	pass(22 * time.Minute)

	got, err = get(t, reader, "", 1<<20)
	require.NoError(t, err)
	assert.JSONEq(t, bodyGhost, string(got.Bytes))
}

// A backlog that stays (a writer that lists keys it never writes) is told once for its count, not at every full read.
func TestReader_PendingBacklogIsToldOnce(t *testing.T) {
	t.Parallel()

	var elapsed atomic.Int64

	src := newFake()
	for i := range pendCap + 44 {
		src.scores["p:ghost"+strconv.Itoa(i)] = int64(1000 + i)
	}

	var logs bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

	reader, err := keysync.NewReader("test", src, deltaset.Config{
		Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
	})
	require.NoError(t, err)

	for n := range 5 {
		// each pass is a full read: the backstop is due again
		elapsed.Store(int64(time.Duration(n) * 11 * time.Minute))

		_, err = reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
		require.NoError(t, err)
	}

	assert.Equal(t, 1, strings.Count(logs.String(), "wait for a key"))
	assert.Contains(t, logs.String(), "dropped=44")
}

// A waiting member that gets a new score as its key lands is wanted by the delta and by the list in the same pass: the
// flag is served once, and the next pass has no change to report (the streams hear one change, not two).
func TestReader_WaitingMemberWithNewScoreIsOneChange(t *testing.T) {
	t.Parallel()

	src := newFake()
	src.scores[keyGhost] = 1000

	reader, err := keysync.NewReader("test", src, deltaset.Config{})
	require.NoError(t, err)

	_, err = get(t, reader, "", 1<<20)
	require.NoError(t, err)

	move(src)

	moved, err := get(t, reader, "", 1<<20)
	require.NoError(t, err)

	src.mu.Lock()
	src.storeNow += 10_000_000
	src.scores[keyGhost] = src.storeNow - 1000
	src.values[keyGhost] = valGhost
	src.mu.Unlock()

	landed, err := get(t, reader, moved.ETag, 1<<20)
	require.NoError(t, err)
	assert.JSONEq(t, bodyGhost, string(landed.Bytes))

	_, err = get(t, reader, landed.ETag, 1<<20)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
}

// A backlog that the deltas list again at every pass (the mark does not move) is told once and does not move the
// members that the list follows.
func TestReader_PendingBacklogOfDeltasIsToldOnce(t *testing.T) {
	t.Parallel()

	src := newFake()
	for i := range pendCap + 44 {
		src.scores["p:ghost"+strconv.Itoa(i)] = int64(1000 + i)
	}

	var logs bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil)))

	reader, err := keysync.NewReader("test", src, deltaset.Config{})
	require.NoError(t, err)

	for range 6 {
		_, err = reader.Get(ctx, objectstore.GetRequest{Key: fileJSON, Limit: 1 << 20}, "p:")
		require.NoError(t, err)
	}

	assert.Equal(t, 1, strings.Count(logs.String(), "wait for a key"))
	assert.Contains(t, logs.String(), "dropped=44")
}

// A member that waited for a backstop interval is not followed again by the full reads that list it: its time is kept.
func TestReader_PendingMemberStaysAgedAcrossFullReads(t *testing.T) {
	t.Parallel()

	var elapsed atomic.Int64

	src := newFake()
	src.scores[keyGhost] = 1000

	reader, err := keysync.NewReader("test", src, deltaset.Config{
		Elapsed: func() time.Duration { return time.Duration(elapsed.Load()) },
	})
	require.NoError(t, err)

	pass := func(at time.Duration) {
		elapsed.Store(int64(at))
		move(src)

		_, passErr := get(t, reader, "", 1<<20)
		require.NoError(t, passErr)
	}

	pass(0)
	// full reads at 11 and 22 minutes, deltas after each
	pass(11 * time.Minute)
	pass(12 * time.Minute)
	pass(22 * time.Minute)
	pass(23 * time.Minute)

	src.mu.Lock()
	defer src.mu.Unlock()

	assert.Equal(t, []string{keyA}, src.asked, "the aged member is not read by the delta after the second full read")
}
