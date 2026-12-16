package segmentstore_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// The line of a connection check names the segments bound to the connection even when the first dial fails at once:
// the segments are known before the dial can start.
func TestConnections_CheckTargetsNameTheSegmentsOfAFastFailure(t *testing.T) {
	t.Parallel()

	const rounds = 3000

	tests := []struct {
		name     string
		conn     string
		wantName string
	}{
		{name: "redis", conn: connCache, wantName: "audience"},
		{name: "valkey", conn: "fast", wantName: "audience"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for range rounds {
				var target atomic.Pointer[connectcheck.Target]

				seen := make(chan string, 1)

				conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
					Kinds: testKinds(t), RetryInterval: time.Microsecond,
					Dialers: map[string]segmentstore.Dialer{
						// the dial fails at once, as a refused connection does: what the line would name is read now
						tt.conn: func(context.Context) (segmentstore.Handle, error) {
							var got string

							for _, attr := range target.Load().After() {
								if attr.Key == "segments" {
									got = attr.Value.String()
								}
							}

							select {
							case seen <- got: // the first dial only
							default:
							}

							return nil, errDial
						},
					},
				})

				targets := conns.CheckTargets()
				for i := range targets {
					if targets[i].Name == tt.conn {
						target.Store(&targets[i])
					}
				}

				require.NotNil(t, target.Load())

				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})

				go func() {
					defer close(done)

					conns.Run(ctx)
				}()

				_, err := conns.Bind(tt.conn, []segmentruntime.BoundDefinition{{Name: "audience"}})
				require.NoError(t, err)

				assert.Equal(t, tt.wantName, <-seen)

				cancel()
				<-done
				require.NoError(t, conns.Shutdown(context.Background()))
			}
		})
	}
}
