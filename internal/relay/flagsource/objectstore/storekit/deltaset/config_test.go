package deltaset_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func TestConfig_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  deltaset.Config
		wantErr bool
	}{
		{name: "count mode", config: deltaset.Config{Mode: deltaset.CountMode}},
		{name: "tombstone mode", config: deltaset.Config{Mode: deltaset.TombstoneMode, Overlap: time.Second}},
		{name: "no mode", config: deltaset.Config{}, wantErr: true},
		{name: "negative overlap", config: deltaset.Config{Mode: deltaset.CountMode, Overlap: -1}, wantErr: true},
		{
			name:    "negative backstop",
			config:  deltaset.Config{Mode: deltaset.CountMode, BackstopEvery: -1},
			wantErr: true,
		},
		{
			name:    "negative reconcile",
			config:  deltaset.Config{Mode: deltaset.CountMode, ReconcileEvery: -1},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.config.Validate()
			if tt.wantErr {
				require.ErrorIs(t, err, deltaset.ErrInvalidConfig)

				_, newErr := deltaset.New(tt.config)
				require.ErrorIs(t, newErr, deltaset.ErrInvalidConfig)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestConfig_WithDefaults(t *testing.T) {
	t.Parallel()

	got := deltaset.Config{Mode: deltaset.CountMode}.WithDefaults()
	assert.Equal(t, deltaset.DefaultOverlap, got.Overlap)
	assert.Equal(t, deltaset.DefaultBackstopEvery, got.BackstopEvery)
	assert.Equal(t, deltaset.DefaultReconcileEvery, got.ReconcileEvery)
	require.NotNil(t, got.Elapsed)
	assert.GreaterOrEqual(t, got.Elapsed(), time.Duration(0))

	kept := deltaset.Config{Mode: deltaset.CountMode, Overlap: time.Second}.WithDefaults()
	assert.Equal(t, time.Second, kept.Overlap)
}

func TestMode_String(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "count", deltaset.CountMode.String())
	assert.Equal(t, "tombstone", deltaset.TombstoneMode.String())
	assert.Equal(t, "invalid", deltaset.Mode(0).String())
}
