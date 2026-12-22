package storekit_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	jsonA   = "a.json"
	flagA   = "p:a"
	fileAll = "sets/all.json"
	objA    = "sets/a.yaml"
	objB    = "sets/b.yaml"
)

var (
	errKVTestChanged = errors.New("changed")
	errKVTestBoom    = errors.New("boom")
)

func TestKeyPattern(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, prefix, want string }{
		{name: "an empty prefix", want: "*"},
		{name: "plain", prefix: "flags/", want: "flags/*"},
		{name: "every meta character", prefix: `*?[]\`, want: `\*\?\[\]\\*`},
		{name: "a caret and a dash", prefix: "^-", want: "^-*"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.KeyPattern(tt.prefix))
		})
	}
}

func TestValueHash(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", storekit.ValueHash(nil))
	assert.NotEqual(t, storekit.ValueHash([]byte("a")), storekit.ValueHash([]byte("b")))
}

func TestKeyFlagFiles(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want  map[string]string
		name  string
		files []storekit.KeyFlagFile
		fail  bool
	}{
		{name: "none", want: map[string]string{}},
		{name: "two", files: []storekit.KeyFlagFile{{Key: jsonA, Prefix: "a:"}, {Key: "b/c.JSON"}},
			want: map[string]string{jsonA: "a:", "b/c.JSON": ""}},
		{name: "not json", files: []storekit.KeyFlagFile{{Key: "a.yaml"}}, fail: true},
		{name: "not clean", files: []storekit.KeyFlagFile{{Key: "/a.json"}}, fail: true},
		{name: "twice", files: []storekit.KeyFlagFile{{Key: jsonA}, {Key: jsonA}}, fail: true},
		{
			name:  "a prefix with a control character",
			files: []storekit.KeyFlagFile{{Key: jsonA, Prefix: "a\n"}},
			fail:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := storekit.KeyFlagFiles(tt.files)

			if tt.fail {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestFlagDocument(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		want    string
		values  [][2]string
		limit   int64
	}{
		{name: "no flag", limit: 100, want: "{}"},
		{
			name:   "two flags",
			limit:  100,
			values: [][2]string{{flagA, `{"x": 1}`}, {"p:b", "2"}},
			want:   `{"a":{"x":1},"b":2}`,
		},
		{name: "not json", limit: 100, values: [][2]string{{flagA, "{"}}, wantErr: storekit.ErrFlagNotJSON},
		{name: "over the limit", limit: 5, values: [][2]string{{flagA, `{"x":1}`}}, wantErr: objectstore.ErrTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := storekit.NewFlagDocument("p:", tt.limit)

			for _, kv := range tt.values {
				err := doc.Add(kv[0], []byte(kv[1]))
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)

					return
				}

				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, string(doc.Bytes()))
		})
	}
}

func TestListNames_ListPage(t *testing.T) {
	t.Parallel()

	virtual := map[string]string{fileAll: "x:", "other.json": ""}
	scanned := []string{objB, objA, "sets/dir/c.yaml", objA, "/bad"}

	req := &objectstore.ListRequest{Prefix: listPrefix}
	names := storekit.ListNames(scanned, virtual, req)
	assert.Equal(t, []string{objA, fileAll, objB, "sets/dir/c.yaml"}, names)

	folder := &objectstore.ListRequest{Prefix: listPrefix, Delimiter: "/"}
	assert.Equal(t, []string{objA, fileAll, objB}, storekit.ListNames(scanned, virtual, folder))

	page, next := storekit.ListPage(names, &objectstore.ListRequest{Limit: 2})
	assert.Equal(t, names[:2], page)
	assert.Equal(t, fileAll, next)

	page, next = storekit.ListPage(names, &objectstore.ListRequest{Limit: 2, Token: fileAll})
	assert.Equal(t, names[2:], page)
	assert.Empty(t, next)

	page, _ = storekit.ListPage(names, &objectstore.ListRequest{Token: testsecret.Decode("c2V0cy96eg==")})
	assert.Empty(t, page)
}

func TestCheckSlotCoverage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		covered int64
		wantErr bool
	}{
		{name: "every slot", covered: storekit.ClusterSlots},
		{name: "none", covered: 0, wantErr: true},
		{name: "one short", covered: storekit.ClusterSlots - 1, wantErr: true},
		{name: "overlapping ranges", covered: storekit.ClusterSlots + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckSlotCoverage(tt.covered)
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, storekit.ErrSlotsUncovered)

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.True(t, fetch.Retryable)
			assert.Equal(t, objectstore.ReasonError, fetch.Reason)
		})
	}
}

func TestLeftOut_Observe(t *testing.T) {
	t.Parallel()

	type read struct {
		table             string
		notFlag, replaced int
		want              storekit.LeftOutChange
	}

	reads := []read{
		{table: "a"},
		{table: "a", notFlag: 2, want: storekit.LeftOutChanged},
		{table: "a", notFlag: 2},
		{table: "b", notFlag: 2, want: storekit.LeftOutChanged},
		{table: "a", notFlag: 3, want: storekit.LeftOutChanged},
		{table: "a", notFlag: 3, replaced: 1, want: storekit.LeftOutChanged},
		{table: "a", want: storekit.LeftOutCleared},
		{table: "a"},
		{table: "a", notFlag: 3, replaced: 1, want: storekit.LeftOutChanged},
		{table: "b", want: storekit.LeftOutCleared},
	}

	var seen storekit.LeftOut

	for i, step := range reads {
		assert.Equal(t, step.want, seen.Observe(step.table, step.notFlag, step.replaced), "read %d", i)
	}
}

func TestListKeys(t *testing.T) {
	t.Parallel()

	page, err := storekit.ListKeys(
		context.Background(),
		objectstore.ListRequest{Prefix: listPrefix},
		storekit.KeyListConfig{
			Virtual: map[string]string{fileAll: "x:", "sets/missing.json": "m:"},
			Scan:    func(context.Context, string) ([]string, error) { return []string{objA}, nil },
			DescribePlain: func(_ context.Context, keys []string) (map[string]objectstore.ListEntry, error) {
				assert.Equal(t, []string{objA}, keys)

				return map[string]objectstore.ListEntry{objA: {Key: objA, Marker: "m1", Size: 3}}, nil
			},
			DescribeVirtual: func(_ context.Context, name string) (objectstore.ListEntry, error) {
				if name == "sets/missing.json" {
					return objectstore.ListEntry{}, objectstore.ErrNotFound
				}

				return objectstore.ListEntry{Key: name, Marker: "mv", Size: 9}, nil
			},
		},
	)
	require.NoError(t, err)
	assert.Empty(t, page.Next)
	assert.Equal(t, []objectstore.ListEntry{
		{Key: objA, Marker: "m1", Size: 3},
		{Key: fileAll, Marker: "mv", Size: 9},
	}, page.Entries)
}

func TestDescribeKeyBatches(t *testing.T) {
	t.Parallel()

	attempts := 0
	got, err := storekit.DescribeKeyBatches(context.Background(), []string{"a", "b", "c"}, storekit.KeyBatchConfig{
		IsChanged: func(err error) bool { return errors.Is(err, errKVTestChanged) },
		DescribeBatch: func(_ context.Context, batch []string) (map[string]objectstore.ListEntry, error) {
			attempts++
			if attempts == 1 {
				return nil, errKVTestChanged
			}

			out := make(map[string]objectstore.ListEntry, len(batch))
			for _, k := range batch {
				out[k] = objectstore.ListEntry{Key: k, Marker: k}
			}

			return out, nil
		},
		ClassifyCtx: func(_ context.Context, err error) error { return err },
		Exhausted:   func(err error) error { return err },
		Backoff:     time.Millisecond,
		BatchSize:   2,
		Retries:     2,
	})
	require.NoError(t, err)
	assert.Len(t, got, 3)
	assert.Equal(t, 3, attempts)
}

func TestEntryFromContent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		want     objectstore.ListEntry
		err      error
		wantErr  error
		value    []byte
		maxBytes int64
	}{
		{
			name:     "valid content",
			key:      objA,
			value:    []byte("abc"),
			maxBytes: 10,
			want:     objectstore.ListEntry{Key: objA, Marker: storekit.ValueHash([]byte("abc")), Size: 3},
		},
		{
			name:     "too large returns oversize marker",
			key:      objA,
			err:      objectstore.ErrTooLarge,
			maxBytes: 10,
			want:     objectstore.ListEntry{Key: objA, Marker: storekit.OversizeMarker, Size: 11},
		},
		{
			name:     "other error propagates",
			key:      objA,
			err:      errKVTestBoom,
			maxBytes: 10,
			wantErr:  errKVTestBoom,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := storekit.EntryFromContent(tt.key, tt.value, tt.err, tt.maxBytes)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
