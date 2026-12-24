package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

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
