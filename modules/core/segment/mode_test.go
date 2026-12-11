package segment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	segAlpha   = "alpha"
	segGhost   = "ghost"
	wantBounds = "between 100ms and 24h"
)

func TestDefinitionModeAndVersion(t *testing.T) {
	t.Parallel()

	base := segment.Definition{Name: segAlpha, Dynamic: true}
	tooLong := string(make([]byte, segment.MaxVersionLen+1))

	tests := []struct {
		version *segment.VersionSpec
		name    string
		mode    segment.Mode
		wantErr string
	}{
		{name: "no mode, no version"},
		{name: "snapshot", mode: segment.ModeSnapshot},
		{name: "lookup", mode: segment.ModeLookup},
		{name: "unknown mode lists the valid ones", mode: "stream", wantErr: `want snapshot or lookup, got "stream"`},
		{name: "zero spec", version: &segment.VersionSpec{}},
		{name: "value", version: &segment.VersionSpec{Value: "v7"}},
		{name: "key", version: &segment.VersionSpec{Key: "seg:alpha:version"}},
		{name: "key and interval", version: &segment.VersionSpec{Key: "k", Interval: time.Second}},
		{
			name:    "interval at the lower bound",
			version: &segment.VersionSpec{Key: "k", Interval: segment.MinVersionInterval},
		},
		{
			name:    "interval at the upper bound",
			version: &segment.VersionSpec{Key: "k", Interval: segment.MaxVersionInterval},
		},
		{name: "value and key", version: &segment.VersionSpec{Value: "v", Key: "k"}, wantErr: "mutually exclusive"},
		{
			name:    "interval without key",
			version: &segment.VersionSpec{Interval: time.Second},
			wantErr: "interval needs a key",
		},
		{
			name: "interval with value", version: &segment.VersionSpec{Value: "v", Interval: time.Second},
			wantErr: "interval needs a key",
		},
		{
			name: "interval too short", version: &segment.VersionSpec{Key: "k", Interval: time.Millisecond},
			wantErr: wantBounds,
		},
		{
			name: "interval too long", version: &segment.VersionSpec{Key: "k", Interval: 25 * time.Hour},
			wantErr: wantBounds,
		},
		{
			name: "negative interval", version: &segment.VersionSpec{Key: "k", Interval: -time.Second},
			wantErr: wantBounds,
		},
		{name: "value too long", version: &segment.VersionSpec{Value: tooLong}, wantErr: "longer than 512"},
		{name: "key too long", version: &segment.VersionSpec{Key: tooLong}, wantErr: "longer than 512"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def := base
			def.Mode, def.Version = tt.mode, tt.version

			err := def.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, segment.ErrInvalidDefinition)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestModeEffective(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mode      segment.Mode
		wantMode  segment.Mode
		wantValid bool
	}{
		{mode: "", wantMode: segment.ModeSnapshot, wantValid: true},
		{mode: segment.ModeSnapshot, wantMode: segment.ModeSnapshot, wantValid: true},
		{mode: segment.ModeLookup, wantMode: segment.ModeLookup, wantValid: true},
		{mode: "other", wantMode: "other", wantValid: false},
	}

	for _, tt := range tests {
		t.Run(string(tt.mode), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantMode, tt.mode.Effective())
			assert.Equal(t, tt.wantValid, tt.mode.Valid())
		})
	}
}

// lookupOnly is a provider that serves lookup and nothing else.
type lookupOnly struct{ segment.NoCapabilities }

func (lookupOnly) Contains(context.Context, []segment.Lookup) error { return nil }

func lookupStore() segment.StoreCapabilities {
	return segment.StoreCapabilities{Provider: lookupOnly{}}
}

func memoryStore() segment.StoreCapabilities {
	src := segmenttest.NewMemorySource(nil)

	return segment.StoreCapabilities{Provider: src, Source: src, Versioner: src}
}

func TestRequireMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mode    segment.Mode
		wantErr string
		store   segment.StoreCapabilities
	}{
		{name: "lookup on a provider", store: lookupStore(), mode: segment.ModeLookup},
		{name: "snapshot on a source", store: memoryStore(), mode: segment.ModeSnapshot},
		{name: "default is snapshot, source ok", store: memoryStore(), mode: ""},
		{
			name: "snapshot on a lookup-only store", store: lookupStore(), mode: segment.ModeSnapshot,
			wantErr: `the store does not support the segment mode: segment "alpha": mode "snapshot", store "redis"`,
		},
		{
			name: "default on a lookup-only store names snapshot", store: lookupStore(), mode: "",
			wantErr: `the store does not support the segment mode: segment "alpha": mode "snapshot", store "redis"`,
		},
		{
			name: "lookup on a store with nothing", store: segment.StoreCapabilities{}, mode: segment.ModeLookup,
			wantErr: `the store does not support the segment mode: segment "alpha": mode "lookup", store "redis"`,
		},
		{
			name: "an unknown mode is unsupported", store: lookupStore(), mode: "stream",
			wantErr: `the store does not support the segment mode: segment "alpha": mode "stream", store "redis"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := segment.RequireMode(segAlpha, tt.mode, "redis", &tt.store)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.True(t, segment.SupportsMode(&tt.store, tt.mode))

				return
			}

			require.ErrorIs(t, err, segment.ErrUnsupportedMode)
			require.EqualError(t, err, tt.wantErr)
			assert.False(t, segment.SupportsMode(&tt.store, tt.mode))
		})
	}
}

func TestRequireVersioner(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		wantErr string
		store   segment.StoreCapabilities
	}{
		{name: "a store that tells versions", store: memoryStore()},
		{
			name: "a lookup-only store", store: lookupStore(),
			wantErr: `the store does not support the segment mode: segment "alpha": ` +
				`a version key needs a store that can tell versions, store "file"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := segment.RequireVersioner(segAlpha, "file", &tt.store)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, segment.ErrUnsupportedMode)
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestStore_Serves(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(nil)

	tests := []struct {
		name      string
		store     segment.StoreCapabilities
		wantServe bool
	}{
		{name: "zero", store: segment.StoreCapabilities{}},
		{name: "provider", store: segment.StoreCapabilities{Provider: src}, wantServe: true},
		{name: "source", store: segment.StoreCapabilities{Source: src}, wantServe: true},
		{name: "versioner", store: segment.StoreCapabilities{Versioner: src}, wantServe: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantServe, tt.store.Serves())
		})
	}
}

func TestDefinitionMissingKeyAndLayout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		wantErr string
		def     segment.Definition
	}{
		{name: "defaults", def: segment.Definition{Name: segAlpha, Dynamic: true}},
		{
			name: "missing notMember",
			def:  segment.Definition{Name: segAlpha, Dynamic: true, MissingKey: segment.MissingNotMember},
		},
		{
			name: "missing unknown",
			def:  segment.Definition{Name: segAlpha, Dynamic: true, MissingKey: segment.MissingUnknown},
		},
		{
			name:    "missing invalid",
			def:     segment.Definition{Name: segAlpha, Dynamic: true, MissingKey: "nope"},
			wantErr: `want notMember or unknown, got "nope"`,
		},
		{
			name: "set layout, snapshot",
			def:  segment.Definition{Name: segAlpha, Dynamic: true, Layout: segment.LayoutSet},
		},
		{
			name: "keys layout, lookup",
			def: segment.Definition{
				Name:    segAlpha,
				Dynamic: true,
				Layout:  segment.LayoutKeys,
				Mode:    segment.ModeLookup,
			},
		},
		{
			name: "keys layout, explicit snapshot",
			def: segment.Definition{
				Name: segAlpha, Dynamic: true, Layout: segment.LayoutKeys, Mode: segment.ModeSnapshot,
			},
			wantErr: `"alpha": layout "keys" with mode "snapshot": the keys layout is lookup-only`,
		},
		{
			name:    "keys layout, default mode is snapshot",
			def:     segment.Definition{Name: segAlpha, Dynamic: true, Layout: segment.LayoutKeys},
			wantErr: `layout "keys" with mode "snapshot": the keys layout is lookup-only`,
		},
		{
			name: "layout invalid", def: segment.Definition{Name: segAlpha, Dynamic: true, Layout: "tree"},
			wantErr: `want set or keys, got "tree"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.def.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, segment.ErrInvalidDefinition)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	keys := segment.Definition{Name: segAlpha, Dynamic: true, Layout: segment.LayoutKeys}
	require.ErrorIs(t, keys.Validate(), segment.ErrKeysSnapshot)
	assert.Equal(t, segment.MissingNotMember, segment.MissingKey("").Effective())
}

// A metadata has a version once the writer announced a change: the hash of a segment written for the first time
// holds the pending mark only.
func TestSDKMeta_HasVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		meta segment.SDKMeta
		want bool
	}{
		{name: "nothing announced", meta: segment.SDKMeta{Pending: true}},
		{name: "a version", meta: segment.SDKMeta{Version: 1}, want: true},
		{name: "a time", meta: segment.SDKMeta{UpdatedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.meta.HasVersion())
		})
	}
}
