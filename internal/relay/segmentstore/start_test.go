package segmentstore_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/startbound"
)

// The first dial of a segment store ends at the start timeout when that comes before the connect timeout of the
// connection (5 seconds when unset): the dialer gets the one start deadline, and the store is reported as an error,
// retried like any store that is down.
func TestConnections_StartTimeoutBoundsTheFirstDial(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const startTimeout = time.Second

		begin := time.Now()
		win := startbound.New(context.Background(), startTimeout)

		defer win.Release()

		var deadline time.Time

		conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
			Kinds: testKinds(t), RetryInterval: time.Hour, Start: win,
			Dialers: map[string]segmentstore.Dialer{
				connCache: func(ctx context.Context) (segmentstore.Handle, error) {
					deadline, _ = ctx.Deadline()
					<-ctx.Done()

					return nil, ctx.Err()
				},
			},
		})

		_, err := conns.Bind(connCache, segment.MissingNotMember, nil)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})

		go func() {
			defer close(done)

			conns.Run(ctx)
		}()

		synctest.Wait()
		assert.Equal(t, "connecting", stateOf(conns, connCache))
		assert.True(t, conns.States()[0].FirstDialPending)

		time.Sleep(startTimeout)
		synctest.Wait()

		assert.Equal(t, stateError, stateOf(conns, connCache), "cut at the start timeout, not at the connect timeout")
		assert.Equal(t, begin.Add(startTimeout), deadline)
		assert.False(t, conns.States()[0].FirstDialPending, "a failed first dial is an outcome")

		cancel()
		<-done
		require.NoError(t, conns.Shutdown(context.Background()))
	})
}
