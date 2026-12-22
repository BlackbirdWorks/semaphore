package keysync_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

var (
	errScanBoom = errors.New("scan failed")
	errCanceled = errors.New("classified cancel")
)

func TestSetKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, prefix, want string
	}{
		{name: "a prefix", prefix: "goff:", want: "goff::updated"},
		{name: "no prefix", prefix: "", want: ":updated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, keysync.SetKey(tt.prefix))
		})
	}
}

func TestSourceFunc(t *testing.T) {
	t.Parallel()

	src := keysync.SourceFunc{
		ProbeFunc: func(context.Context, string, int64) (keysync.Snapshot, error) {
			return keysync.Snapshot{Count: 2, StoreNow: 100}, nil
		},
		ScanFunc: func(context.Context, string) ([]string, error) {
			return []string{keyA}, nil
		},
		ValuesFunc: func(_ context.Context, _ []string, _ int64, visit func(string, []byte) error) error {
			return visit(keyA, []byte("true"))
		},
	}

	snap, err := src.Probe(context.Background(), "p:", keysync.AllScores)
	require.NoError(t, err)
	assert.Equal(t, keysync.Snapshot{Count: 2, StoreNow: 100}, snap)

	keys, err := src.Scan(context.Background(), "p:")
	require.NoError(t, err)
	assert.Equal(t, []string{keyA}, keys)

	var seen string

	err = src.Values(context.Background(), keys, 100, func(k string, v []byte) error {
		seen = k + "=" + string(v)

		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, "p:a=true", seen)
}

func TestReader_RetainMatching_GetFlagFile(t *testing.T) {
	t.Parallel()

	const flagFileName = "flags.json"

	tests := []struct {
		scanErr error
		wantErr error
		name    string
		wantDoc string
		cancel  bool
	}{
		{
			name:    "reads virtual flag file and retains matching keys",
			wantDoc: `{"a":true}`,
		},
		{
			name:    "wraps non-context error",
			scanErr: errScanBoom,
			wantErr: errScanBoom,
		},
		{
			name:    "classifies canceled context",
			cancel:  true,
			scanErr: context.Canceled,
			wantErr: errCanceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := keysync.SourceFunc{
				ProbeFunc: func(context.Context, string, int64) (keysync.Snapshot, error) {
					return keysync.Snapshot{}, keysync.ErrRefused
				},
				ScanFunc: func(context.Context, string) ([]string, error) {
					if tt.scanErr != nil {
						return nil, tt.scanErr
					}

					return []string{keyA}, nil
				},
				ValuesFunc: func(_ context.Context, _ []string, _ int64, visit func(string, []byte) error) error {
					return visit(keyA, []byte("true"))
				},
			}

			reader, err := keysync.NewReader("test", src, deltaset.Config{})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			if tt.cancel {
				cancel()
			} else {
				defer cancel()
			}

			obj, err := reader.GetFlagFile(
				ctx,
				objectstore.GetRequest{Key: flagFileName, Limit: 1024},
				"p:",
				func(context.Context, error) error { return errCanceled },
			)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantDoc, string(obj.Bytes))
			assert.Len(t, reader.Stats(), 1)

			reader.RetainMatching([]string{flagFileName, otherFileJSON}, map[string]string{flagFileName: "p:"})
			assert.Len(t, reader.Stats(), 1)

			reader.RetainMatching([]string{otherFileJSON}, map[string]string{flagFileName: "p:"})
			assert.Empty(t, reader.Stats())
		})
	}
}
