package segmentstore_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// The start check of a connection that no segment uses is skipped: the bound of the check ends it, and that is no
// failure. A connection that segments use and that does not answer is still reported as failed.
func TestConnections_CheckTargetsRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantResult connectcheck.Verdict
		wantClass  connectcheck.Class
		wantWarn   bool
		bound      bool
		// known says that the definitions of the first complete read are bound.
		known bool
		// wantAtOnce is true when the check ends without waiting for its bound.
		wantAtOnce bool
	}{
		{name: "no segment uses the connection", wantResult: connectcheck.ResultSkipped},
		{
			name: "the definitions are known and none uses the connection", known: true,
			wantResult: connectcheck.ResultSkipped, wantAtOnce: true,
		},
		{
			name: "the definitions are known and segments use the connection", known: true, bound: true,
			wantResult: connectcheck.ResultFailed, wantClass: connectcheck.ClassTimeout, wantWarn: true,
		},
		{
			name: "segments use a connection that does not answer", bound: true,
			wantResult: connectcheck.ResultFailed, wantClass: connectcheck.ClassTimeout, wantWarn: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				logs := &strings.Builder{}
				ctx, cancel := context.WithCancel(t.Context())
				conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
					Kinds: testKinds(t),
					Dialers: map[string]segmentstore.Dialer{
						connFast: func(dialCtx context.Context) (segmentstore.Handle, error) {
							<-dialCtx.Done()

							return nil, fmt.Errorf("dial: %w", dialCtx.Err())
						},
					},
				})

				var targets []connectcheck.Target

				all := conns.CheckTargets()
				for i := range all {
					if all[i].Name == connFast {
						targets = append(targets, all[i])
					}
				}

				require.Len(t, targets, 1)

				done := make(chan struct{})

				go func() {
					defer close(done)

					conns.Run(ctx)
				}()

				if tt.bound {
					_, err := conns.Bind(connFast, []segmentruntime.BoundDefinition{{Name: boundSegment}})
					require.NoError(t, err)
				}

				if tt.known {
					conns.DefinitionsKnown()
					conns.DefinitionsKnown() // safe to call again
				}

				var got connectcheck.Result

				started := clock.Start()
				checkCtx := logctx.With(ctx, slog.New(slog.NewTextHandler(logs, nil)))
				connectcheck.Run(checkCtx, targets, func(res *connectcheck.Result) { got = *res })

				assert.Equal(t, tt.wantAtOnce, clock.Since(started) == 0) // the clock of the bubble
				assert.Equal(t, tt.wantResult, got.Result)
				assert.Equal(t, tt.wantClass, got.Class)
				assert.Equal(t, tt.wantWarn, strings.Contains(logs.String(), "level=WARN"), logs.String())

				cancel()
				<-done
				require.NoError(t, conns.Shutdown(context.Background()))
			})
		})
	}
}
