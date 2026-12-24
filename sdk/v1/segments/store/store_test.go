package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestMeta_EffectiveFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		meta store.Meta
		want int
	}{
		{name: "absent defaults to MetaFormat", meta: store.Meta{}, want: store.MetaFormat},
		{name: "explicit 1", meta: store.Meta{Format: 1}, want: 1},
		{name: "unsupported 2", meta: store.Meta{Format: 2, FormatUnsupported: true}, want: 2},
		{name: "invalid unsupported 0", meta: store.Meta{Format: 0, FormatUnsupported: true}, want: 0},
		{name: "invalid unsupported -1", meta: store.Meta{Format: -1, FormatUnsupported: true}, want: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.meta.EffectiveFormat())
		})
	}
}

func TestMeta_FormatLabel(t *testing.T) {
	t.Parallel()

	const labelInvalid = "invalid"

	tests := []struct {
		name string
		want string
		meta store.Meta
	}{
		{name: "absent prints 1", meta: store.Meta{}, want: "1"},
		{name: "explicit 1 prints 1", meta: store.Meta{Format: 1}, want: "1"},
		{name: "unsupported 2 prints 2", meta: store.Meta{Format: 2, FormatUnsupported: true}, want: "2"},
		{name: "invalid unsupported 0 prints invalid", meta: store.Meta{FormatUnsupported: true}, want: labelInvalid},
		{
			name: "invalid unsupported -1 prints invalid",
			meta: store.Meta{Format: -1, FormatUnsupported: true},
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

func TestLease_Check(t *testing.T) {
	t.Parallel()

	const leaseTok = "tok"

	ref := &store.Ref{Name: "vip", Key: "k:{vip}", Layout: store.LayoutSet}

	tests := []struct {
		lease   *store.Lease
		wantErr error
		name    string
	}{
		{name: "valid lease", lease: &store.Lease{Ref: ref, Token: leaseTok, TTL: time.Minute}},
		{name: "nil lease", lease: nil, wantErr: store.ErrBadOptions},
		{name: "missing ref", lease: &store.Lease{Token: leaseTok, TTL: time.Minute}, wantErr: store.ErrBadOptions},
		{name: "empty token", lease: &store.Lease{Ref: ref, TTL: time.Minute}, wantErr: store.ErrBadOptions},
		{name: "zero ttl", lease: &store.Lease{Ref: ref, Token: leaseTok}, wantErr: store.ErrBadOptions},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.lease.Check()
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}
