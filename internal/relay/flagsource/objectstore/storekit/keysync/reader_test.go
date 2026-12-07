package keysync_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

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
	probeErr  error
	scanErr   error
	valuesErr error
	values    map[string]string
	scores    map[string]int64
	mu        sync.Mutex
}

func (f *fakeSource) Probe(_ context.Context, _ string, since int64) (keysync.Snapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.probeErr != nil {
		return keysync.Snapshot{}, f.probeErr
	}

	snap := keysync.Snapshot{Count: len(f.scores), StoreNow: 1_000_000}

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
		scores: map[string]int64{keyA: 1000, keyB: 1000},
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
