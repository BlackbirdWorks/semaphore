package redisproto_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

const (
	metaTime     = "2026-12-01T10:00:00Z"
	metaSet      = "set"
	metaSnapshot = "snapshot"
	labelInvalid = "invalid"
)

func TestMetaReadFields(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{
		redisproto.MetaFieldVersion, redisproto.MetaFieldUpdatedAt, redisproto.MetaFieldMembers,
		redisproto.MetaFieldLayout, redisproto.MetaFieldMode, redisproto.MetaFieldPending,
		redisproto.MetaFieldFormat, redisproto.MetaFieldNormalize, redisproto.MetaFieldMaxIDBytes,
		redisproto.MetaFieldWriter,
	}, redisproto.MetaReadFields())
}

func TestDecodeMetaReply(t *testing.T) {
	t.Parallel()

	updated := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name            string
		wantFormatLabel string
		values          []string
		present         []bool
		wantMeta        redisproto.Meta
		wantPending     bool
		wantFound       bool
		wantBad         bool
		wantUnsupported bool
	}{
		{
			name:    "no hash",
			values:  make([]string, 10),
			present: make([]bool, 10),
		},
		{
			name:    "the fields the SDK writes without format",
			values:  []string{"3", metaTime, "", metaSet, metaSnapshot, "", "", "", "", ""},
			present: []bool{true, true, false, true, true, false, false, false, false, false},
			wantMeta: redisproto.Meta{
				Version: 3, UpdatedAt: updated, Layout: metaSet, Mode: metaSnapshot,
			},
			wantFormatLabel: "1",
			wantFound:       true,
		},
		{
			name:    "format 1 with hints count and pending",
			values:  []string{"4", metaTime, "12", "keys", "lookup", "c1", "1", "trimLower", "512", "v1.2.3"},
			present: []bool{true, true, true, true, true, true, true, true, true, true},
			wantMeta: redisproto.Meta{
				Version: 4, UpdatedAt: updated, Layout: "keys", Mode: "lookup", Members: 12, HasMembers: true,
				Format: 1, Normalize: "trimLower", MaxIDBytes: 512, HasMaxIDBytes: true, Writer: "v1.2.3",
			},
			wantFormatLabel: "1",
			wantPending:     true,
			wantFound:       true,
		},
		{
			name:    "malformed maxIdBytes hint is ignored",
			values:  []string{"4", metaTime, "", metaSet, metaSnapshot, "", "1", "none", "0512", ""},
			present: []bool{true, true, false, true, true, false, true, true, true, false},
			wantMeta: redisproto.Meta{
				Version: 4, UpdatedAt: updated, Layout: metaSet, Mode: metaSnapshot, Format: 1, Normalize: "none",
			},
			wantFormatLabel: "1",
			wantFound:       true,
		},
		{
			name:            "a pending mark alone is a segment written for the first time",
			values:          []string{"", "", "", "", "", "c1", "", "", "", ""},
			present:         []bool{false, false, false, false, false, true, false, false, false, false},
			wantFormatLabel: "1",
			wantPending:     true,
			wantFound:       true,
		},
		{
			name:            "format 2 without format 1 required fields returns unsupported",
			values:          []string{"", "", "", "", "", "p1", "2", "", "", ""},
			present:         []bool{false, false, false, false, false, true, true, false, false, false},
			wantMeta:        redisproto.Meta{Format: 2, FormatUnsupported: true},
			wantFormatLabel: "2",
			wantPending:     true,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:            "non-numeric format does not echo raw text",
			values:          []string{"3", metaTime, "", metaSet, metaSnapshot, "", "secret-raw", "", "", ""},
			present:         []bool{true, true, false, true, true, false, true, false, false, false},
			wantMeta:        redisproto.Meta{FormatUnsupported: true},
			wantFormatLabel: labelInvalid,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:            "format zero is unsupported",
			values:          []string{"", "", "", "", "", "", "0", "", "", ""},
			present:         []bool{false, false, false, false, false, false, true, false, false, false},
			wantMeta:        redisproto.Meta{FormatUnsupported: true},
			wantFormatLabel: labelInvalid,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:            "format negative is unsupported",
			values:          []string{"", "", "", "", "", "", "-1", "", "", ""},
			present:         []bool{false, false, false, false, false, false, true, false, false, false},
			wantMeta:        redisproto.Meta{FormatUnsupported: true},
			wantFormatLabel: labelInvalid,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:            "format leading zero is unsupported",
			values:          []string{"", "", "", "", "", "", "01", "", "", ""},
			present:         []bool{false, false, false, false, false, false, true, false, false, false},
			wantMeta:        redisproto.Meta{FormatUnsupported: true},
			wantFormatLabel: labelInvalid,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:            "format fraction is unsupported",
			values:          []string{"", "", "", "", "", "", "1.5", "", "", ""},
			present:         []bool{false, false, false, false, false, false, true, false, false, false},
			wantMeta:        redisproto.Meta{FormatUnsupported: true},
			wantFormatLabel: labelInvalid,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:            "format overflow is unsupported",
			values:          []string{"", "", "", "", "", "", "99999999999999999999999999", "", "", ""},
			present:         []bool{false, false, false, false, false, false, true, false, false, false},
			wantMeta:        redisproto.Meta{FormatUnsupported: true},
			wantFormatLabel: labelInvalid,
			wantFound:       true,
			wantUnsupported: true,
		},
		{
			name:    "empty maxIdBytes is ignored",
			values:  []string{"3", metaTime, "", metaSet, metaSnapshot, "", "1", "", "", ""},
			present: []bool{true, true, false, true, true, false, true, false, true, false},
			wantMeta: redisproto.Meta{
				Version: 3, UpdatedAt: updated, Layout: metaSet, Mode: metaSnapshot, Format: 1,
			},
			wantFormatLabel: "1",
			wantFound:       true,
		},
		{
			name:    "non-digit maxIdBytes is ignored",
			values:  []string{"3", metaTime, "", metaSet, metaSnapshot, "", "1", "", "12a", ""},
			present: []bool{true, true, false, true, true, false, true, false, true, false},
			wantMeta: redisproto.Meta{
				Version: 3, UpdatedAt: updated, Layout: metaSet, Mode: metaSnapshot, Format: 1,
			},
			wantFormatLabel: "1",
			wantFound:       true,
		},
		{
			name:    "overflowing maxIdBytes is ignored",
			values:  []string{"3", metaTime, "", metaSet, metaSnapshot, "", "1", "", "99999999999999999999999999", ""},
			present: []bool{true, true, false, true, true, false, true, false, true, false},
			wantMeta: redisproto.Meta{
				Version: 3, UpdatedAt: updated, Layout: metaSet, Mode: metaSnapshot, Format: 1,
			},
			wantFormatLabel: "1",
			wantFound:       true,
		},
		{
			name:    "a version that is not an integer",
			values:  []string{"x", metaTime, "", metaSet, metaSnapshot, "", "", "", "", ""},
			present: []bool{true, true, false, true, true, false, false, false, false, false},
			wantBad: true,
		},
		{
			name:    "a field is missing",
			values:  []string{"3", "", "", metaSet, metaSnapshot, "", "", "", "", ""},
			present: []bool{true, false, false, true, true, false, false, false, false, false},
			wantBad: true,
		},
		{name: "the wrong number of values", values: []string{"3"}, present: []bool{true}, wantBad: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reply, found, err := redisproto.DecodeMetaReply(tt.values, tt.present)

			if tt.wantBad {
				require.ErrorIs(t, err, redisproto.ErrBadMeta)
				assert.False(t, found)

				return
			}

			if tt.wantUnsupported {
				require.ErrorIs(t, err, redisproto.ErrUnsupportedFormat)
				assert.NotContains(t, err.Error(), "secret-raw")
				assert.Equal(t, tt.wantFound, found)
				assert.Equal(t, tt.wantPending, reply.Pending)
				assert.Equal(t, tt.wantMeta, reply.Meta)
				assert.Equal(t, tt.wantFormatLabel, reply.Meta.FormatLabel())

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantFound, found)
			assert.Equal(t, tt.wantPending, reply.Pending)
			assert.Equal(t, tt.wantMeta, reply.Meta)

			if tt.wantFormatLabel != "" {
				assert.Equal(t, tt.wantFormatLabel, reply.Meta.FormatLabel())
			}
		})
	}
}
