package usage_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// announced is a retention source with a fixed answer that counts its reads.
type announced struct {
	err   error
	note  usage.Retentions
	reads atomic.Int64
	found bool
}

func (a *announced) Retentions(context.Context) (usage.Retentions, bool, error) {
	a.reads.Add(1)

	return a.note, a.found, a.err
}

func TestClient_RetentionSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantHorizon time.Time
		source      *announced
		name        string
		opts        []usage.Option
	}{
		{
			name:        "announced",
			source:      &announced{found: true, note: usage.Retentions{LastUsed: 48 * time.Hour}},
			wantHorizon: now().Add(-48 * time.Hour),
		},
		{
			name:        "told wins over announced",
			source:      &announced{found: true, note: usage.Retentions{LastUsed: 48 * time.Hour}},
			opts:        []usage.Option{usage.WithLastUsedRetention(24 * time.Hour)},
			wantHorizon: now().Add(-24 * time.Hour),
		},
		{name: "no note: as if told nothing", source: &announced{}},
		{name: "unreadable: as if told nothing, no error", source: &announced{err: errBoom}},
		{name: "announced never prunes", source: &announced{found: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := append([]usage.Option{usage.WithRetentionSource(tt.source)}, tt.opts...)
			with := newRig(opts...)

			for range 2 {
				horizon, err := with.client.Horizon(t.Context())
				require.NoError(t, err)
				assert.Equal(t, tt.wantHorizon, horizon)
			}

			assert.EqualValues(t, 1, tt.source.reads.Load(), "the note is read once")
		})
	}
}
