package segmentstore_test

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

var errPlain = errors.New("valkey client is closing or unable to connect valkey")

// The class of a failed check is the most specific evidence the check saw: a dial that was refused stays refused when
// a later try fails with a errPlain error of the client (the one of a client that was closed between two tries).
func TestConnections_CheckClassKeepsTheNetworkErrorOverAPlainSentinel(t *testing.T) {
	t.Parallel()

	refused := connectcheck.Tag(segmentstore.ErrUnavailable, syscall.ECONNREFUSED)

	tests := []struct {
		want  connectcheck.Class
		name  string
		tries []error
	}{
		{name: "refused then a errPlain sentinel", tries: []error{refused, errPlain}, want: connectcheck.ClassRefused},
		{name: "a errPlain sentinel only", tries: []error{errPlain}, want: connectcheck.ClassOther},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32

			conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
				Kinds: testKinds(t), RetryInterval: time.Millisecond,
				Dialers: map[string]segmentstore.Dialer{
					connFast: func(context.Context) (segmentstore.Handle, error) {
						n := int(calls.Add(1)) - 1

						return nil, tt.tries[min(n, len(tt.tries)-1)]
					},
				},
			})

			var target *connectcheck.Target

			targets := conns.CheckTargets()
			for i := range targets {
				if targets[i].Name == connFast {
					target = &targets[i]
				}
			}

			require.NotNil(t, target)

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})

			go func() {
				defer close(done)

				conns.Run(ctx)
			}()

			_, err := conns.Bind(connFast, []segmentruntime.BoundDefinition{{Name: boundSegment}})
			require.NoError(t, err)

			checkCtx, stop := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer stop()

			got := target.Check(checkCtx)

			cancel()
			<-done
			require.NoError(t, conns.Shutdown(context.Background()))
			require.Error(t, got)
			assert.Equal(t, tt.want, connectcheck.ClassOf(got))
			assert.GreaterOrEqual(t, int(calls.Load()), len(tt.tries))
		})
	}
}
