package mongostore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func TestMongoStore_New_InvalidTimingFailsWithoutConnecting(t *testing.T) {
	t.Parallel()

	const uri = "mongodb://127.0.0.1:27017"

	tests := []struct {
		wantErr error
		name    string
		timing  deltaset.Config
	}{
		{
			name:    "negative overlap",
			timing:  deltaset.Config{Overlap: -time.Second},
			wantErr: deltaset.ErrInvalidConfig,
		},
		{
			name:    "negative backstop",
			timing:  deltaset.Config{BackstopEvery: -time.Second},
			wantErr: deltaset.ErrInvalidConfig,
		},
		{
			name:    "negative stale grace",
			timing:  deltaset.Config{StaleGrace: -time.Second},
			wantErr: deltaset.ErrInvalidConfig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := mongostore.New(&mongostore.Config{
				URI:      storekit.NewSecret(uri),
				Database: database,
				Timing:   tt.timing,
			})
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}
