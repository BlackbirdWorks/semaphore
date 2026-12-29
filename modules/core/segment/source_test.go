package segment_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

func TestErrUnsupportedFormat(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "the segment metadata format is not supported", segment.ErrUnsupportedFormat.Error())
	assert.True(t, segment.IsStoreAnswered(segment.ErrUnsupportedFormat))
}

func TestSDKMeta_EffectiveFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		meta segment.SDKMeta
		want int
	}{
		{name: "absent defaults to MetaFormat", meta: segment.SDKMeta{}, want: segment.MetaFormat},
		{name: "explicit 1", meta: segment.SDKMeta{Format: 1}, want: 1},
		{name: "unsupported 2", meta: segment.SDKMeta{Format: 2, FormatUnsupported: true}, want: 2},
		{name: "invalid unsupported 0", meta: segment.SDKMeta{FormatUnsupported: true}, want: 0},
		{name: "invalid unsupported -1", meta: segment.SDKMeta{Format: -1, FormatUnsupported: true}, want: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.meta.EffectiveFormat())
		})
	}
}

func TestSDKMeta_FormatLabel(t *testing.T) {
	t.Parallel()

	const labelInvalid = "invalid"

	tests := []struct {
		name string
		want string
		meta segment.SDKMeta
	}{
		{name: "absent prints 1", meta: segment.SDKMeta{}, want: "1"},
		{name: "explicit 1 prints 1", meta: segment.SDKMeta{Format: 1}, want: "1"},
		{name: "unsupported 2 prints 2", meta: segment.SDKMeta{Format: 2, FormatUnsupported: true}, want: "2"},
		{
			name: "invalid unsupported 0 prints invalid",
			meta: segment.SDKMeta{FormatUnsupported: true},
			want: labelInvalid,
		},
		{
			name: "invalid unsupported -1 prints invalid",
			meta: segment.SDKMeta{Format: -1, FormatUnsupported: true},
			want: labelInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.meta.FormatLabel())
		})
	}
}

func TestReadScan(t *testing.T) {
	t.Parallel()

	broken := errors.New("broken") //nolint:err113 // a test error
	cut := fmt.Errorf("moved: %w", segment.ErrScanInterrupted)

	tests := []struct {
		name     string
		results  []error // of each run, in order
		canceled bool
		wantRuns int
		wantErr  error
	}{
		{name: "a whole read", results: []error{nil}, wantRuns: 1},
		{name: "another failure is not read again", results: []error{broken}, wantRuns: 1, wantErr: broken},
		{name: "interrupted once", results: []error{cut, nil}, wantRuns: 2},
		{
			name: "always interrupted", results: []error{cut, cut, cut, nil},
			wantRuns: 1 + segment.MaxScanRestarts, wantErr: segment.ErrScanInterrupted,
		},
		{
			name: "nothing is read again after the end of the context", results: []error{cut, nil}, canceled: true,
			wantRuns: 1, wantErr: segment.ErrScanInterrupted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tt.canceled {
				cancel()
			}

			runs := 0
			err := segment.ReadScan(ctx, func() error {
				runs++

				return tt.results[runs-1]
			})

			assert.Equal(t, tt.wantRuns, runs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}
