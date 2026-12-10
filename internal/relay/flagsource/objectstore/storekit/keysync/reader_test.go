package keysync_test

import (
	"context"
	"errors"
	"slices"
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
)

const (
	keyA   = "p:a"
	keyB   = "p:b"
	bodyAB = `{"a":{"v":1},"b":{"v":2}}`
)

var errSource = errors.New("the source failed")

// fakeSource is a store of keys with a sorted set.
type fakeSource struct {
	// probeErrs fails the probe with the number given (from 1), whatever probeErr says.
	probeErrs map[int]error
	// outside are members of the set that are no flags of the prefix.
	outside map[string]int64
	// onScan runs just before the keys are listed (a writer between the probe and the keys).
	onScan    func(f *fakeSource)
	probeErr  error
	scanErr   error
	valuesErr error
	values    map[string]string
	scores    map[string]int64
	asked     []string
	probes    int
	storeNow  int64
	mu        sync.Mutex
}

func (f *fakeSource) Probe(_ context.Context, _ string, since int64) (keysync.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.probes++

	failure := f.probeErrs[f.probes]
	if failure != nil {
		return keysync.Snapshot{}, failure
	}

	if f.probeErr != nil {
		return keysync.Snapshot{}, f.probeErr
	}

	snap := keysync.Snapshot{Count: len(f.scores) + len(f.outside), StoreNow: f.storeNow}

	for key, score := range f.outside {
		snap.Members = append(snap.Members, keysync.Member{Key: key, Score: score})
	}

	for key, score := range f.scores {
		if since == keysync.AllScores || score >= since {
			snap.Members = append(snap.Members, keysync.Member{Key: key, Score: score})
		}
	}

	return snap, nil
}

func (f *fakeSource) Scan(context.Context, string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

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

	if f.valuesErr != nil {
		return f.valuesErr
	}

	f.asked = append(f.asked, keys...)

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
		values: map[string]string{keyA: `{"v":1}`, keyB: `{"v":2}`},
		scores: map[string]int64{keyA: 1000, keyB: 1000}, storeNow: 1_000_000,
	}
}

func get(t *testing.T, reader *keysync.Reader, etag string, limit int64) (objectstore.Object, error) {
	t.Helper()

	got, err := reader.Get(t.Context(), objectstore.GetRequest{Key: "f.json", ETag: etag, Limit: limit}, "p:")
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
		{name: "a set: the second pass is a delta", arrange: func(*fakeSource) {}, limit: 1 << 20,
			wantBody: bodyAB, wantDelta: 1},
		{name: "no set: every pass reads in full", arrange: func(f *fakeSource) { f.scores = nil }, limit: 1 << 20,
			wantBody: bodyAB},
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
		{name: "a value is compacted", arrange: func(f *fakeSource) { f.values[keyB] = "{ \"v\": 2 }" },
			limit: 1 << 20, wantBody: bodyAB, wantDelta: 1},
		{
			name:    "the second probe of a full read fails",
			arrange: func(f *fakeSource) { f.probeErrs = map[int]error{2: errSource} },
			limit:   1 << 20,
			wantErr: errSource,
		},
		{name: "a value that is no JSON is left out", arrange: func(f *fakeSource) { f.values[keyB] = "{" },
			limit: 1 << 20, wantBody: `{"a":{"v":1}}`, wantDelta: 1},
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

	reader.Retain([]string{"other.json"})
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

// A flag that lived and died between the two reads of the set leaves the set as it was but shows as a key with no
// member in the keys read: that read is read again, and only a key with no member that is still there at the last
// attempt is recorded as the offset of the count.
func TestReader_FlagThatLivedAndDiedBetweenTheReads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// goneAfter is the scan from which the key with no member is no more in the store; 0 keeps it.
		goneAfter       int
		wantOffset      int
		wantUnreconcile bool
		wantProbes      int
	}{
		{name: "gone at the second read", goneAfter: 2, wantProbes: 4},
		{name: "gone at the third read", goneAfter: 3, wantProbes: 6},
		{name: "still there at the last read", wantOffset: -1, wantUnreconcile: true, wantProbes: 6},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newFake()
			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			scans := 0
			src.onScan = func(held *fakeSource) {
				scans++

				if tt.goneAfter != 0 && scans >= tt.goneAfter {
					delete(held.values, "p:ghost")

					return
				}

				held.values["p:ghost"] = `{"v":9}`
			}

			got, err := get(t, reader, "", 1<<20)
			require.NoError(t, err)

			stats := reader.Stats()[0].Stats
			assert.Equal(t, tt.wantOffset, stats.CountOffset)
			assert.Equal(t, tt.wantUnreconcile, stats.Unreconciled)
			assert.Equal(t, tt.wantProbes, src.probes)

			if tt.goneAfter != 0 {
				assert.JSONEq(t, bodyAB, string(got.Bytes))
			}
		})
	}
}
