package redisproto_test

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

const (
	fieldVersion = "version"
	fieldOther   = "other"
	modeLookup   = "lookup"
	layoutKeys   = "keys"
	fieldUpdated = "updatedAt"
)

func TestDefaultKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		layout segment.Layout
		want   string
	}{
		{name: "set with the default prefix", layout: segment.LayoutSet, want: "semaphore:segment:{vip}"},
		{name: "empty layout is a set", prefix: "p:", want: "p:{vip}"},
		{name: layoutKeys, prefix: "p:", layout: segment.LayoutKeys, want: "p:vip:"},
		{name: "keys with the default prefix", layout: segment.LayoutKeys, want: "semaphore:segment:vip:"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.DefaultKey(tt.prefix, "vip", tt.layout))
		})
	}
}

func TestMetaKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		want   string
	}{
		{name: "default prefix", want: "semaphore:segment:{vip}:meta"},
		{name: "own prefix", prefix: "p:", want: "p:{vip}:meta"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.MetaKey(tt.prefix, "vip"))
		})
	}
}

func TestDecodeMeta(t *testing.T) {
	t.Parallel()

	good := []string{
		fieldVersion,
		"7",
		fieldUpdated,
		"2026-12-09T10:00:00+02:00",
		"members",
		"12",
		"layout",
		"set",
		"mode",
		modeLookup,
		fieldOther,
		"ignored",
	}

	tests := []struct {
		name    string
		pairs   []string
		want    redisproto.Meta
		wantErr bool
	}{
		{
			name: "complete, in UTC", pairs: good,
			want: redisproto.Meta{
				Version: 7, Members: 12, HasMembers: true, Layout: "set", Mode: modeLookup,
				UpdatedAt: time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC),
			},
		},
		{
			name:  "with an epoch: the record reads as before and keeps it",
			pairs: slices.Concat(good, []string{"epoch", "epoch-a"}),
			want: redisproto.Meta{
				Version: 7, Members: 12, HasMembers: true, Layout: metaSet, Mode: modeLookup, Epoch: "epoch-a",
				UpdatedAt: time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC),
			},
		},
		{
			name: "without a count of members",
			pairs: []string{
				fieldVersion,
				"7",
				fieldUpdated,
				"2026-12-09T10:00:00Z",
				"layout",
				layoutKeys,
				"mode",
				modeLookup,
			},
			want: redisproto.Meta{
				Version:   7,
				Layout:    layoutKeys,
				Mode:      modeLookup,
				UpdatedAt: time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC),
			},
		},
		{name: "odd list", pairs: []string{"version"}, wantErr: true},
		{name: "empty", pairs: nil, wantErr: true},
		{name: "bad number", pairs: append([]string{fieldVersion, "x"}, good[2:]...), wantErr: true},
		{name: "bad time", pairs: append([]string{fieldUpdated, "x"}, good...), wantErr: true},
		{name: "missing field", pairs: good[2:], wantErr: true},
		{
			name: "a repeated field does not stand for the one that is missing",
			pairs: []string{
				fieldVersion, "3", fieldVersion, "4", fieldUpdated, "2026-12-09T10:00:00Z", redisproto.MetaFieldLayout,
				layoutKeys,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := redisproto.DecodeMeta(tt.pairs)
			if tt.wantErr {
				require.ErrorIs(t, err, redisproto.ErrBadMeta)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
