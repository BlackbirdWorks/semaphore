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
)

func TestMetaReadFields(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{
		redisproto.MetaFieldVersion, redisproto.MetaFieldUpdatedAt, redisproto.MetaFieldMembers,
		redisproto.MetaFieldLayout, redisproto.MetaFieldMode, redisproto.MetaFieldPending,
	}, redisproto.MetaReadFields())
}

func TestDecodeMetaReply(t *testing.T) {
	t.Parallel()

	updated := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		values      []string
		present     []bool
		wantMeta    redisproto.Meta
		wantPending bool
		wantFound   bool
		wantBad     bool
	}{
		{
			name:    "no hash",
			values:  make([]string, 6),
			present: make([]bool, 6),
		},
		{
			name:    "the fields the SDK writes",
			values:  []string{"3", metaTime, "", metaSet, metaSnapshot, ""},
			present: []bool{true, true, false, true, true, false},
			wantMeta: redisproto.Meta{
				Version: 3, UpdatedAt: updated, Layout: metaSet, Mode: metaSnapshot,
			},
			wantFound: true,
		},
		{
			name:    "with a count and a pending change",
			values:  []string{"4", metaTime, "12", "keys", "lookup", "c1"},
			present: []bool{true, true, true, true, true, true},
			wantMeta: redisproto.Meta{
				Version: 4, UpdatedAt: updated, Layout: "keys", Mode: "lookup", Members: 12, HasMembers: true,
			},
			wantPending: true,
			wantFound:   true,
		},
		{
			name:        "a pending mark alone is a segment written for the first time",
			values:      []string{"", "", "", "", "", "c1"},
			present:     []bool{false, false, false, false, false, true},
			wantPending: true,
			wantFound:   true,
		},
		{
			name:    "a version that is not an integer",
			values:  []string{"x", metaTime, "", metaSet, metaSnapshot, ""},
			present: []bool{true, true, false, true, true, false},
			wantBad: true,
		},
		{
			name:    "a field is missing",
			values:  []string{"3", "", "", metaSet, metaSnapshot, ""},
			present: []bool{true, false, false, true, true, false},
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

			require.NoError(t, err)
			assert.Equal(t, tt.wantFound, found)
			assert.Equal(t, tt.wantPending, reply.Pending)
			assert.Equal(t, tt.wantMeta, reply.Meta)
		})
	}
}
