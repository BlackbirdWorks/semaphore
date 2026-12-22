package flagruntime_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

func TestEngine_AwaitDecision_WhenStopped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		revision uint64
		wantGen  uint64
	}{
		{name: "undecided revision returns ErrStopped", revision: 99, wantErr: flagruntime.ErrStopped},
		{name: "zero revision returns immediately", revision: 0, wantErr: nil, wantGen: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(t, flagruntime.Hooks{})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})

			go func() {
				defer close(done)

				r.eng.Run(ctx)
			}()

			cancel()
			<-done

			waitCtx, waitCancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer waitCancel()

			dec, err := r.eng.AwaitDecision(waitCtx, tt.revision)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantGen, dec.Running)
		})
	}
}
