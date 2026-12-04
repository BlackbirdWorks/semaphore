package segmentstore_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// dialLog records the deadline of each dial call and makes every call wait for the end of its context.
type dialLog struct {
	deadlines []time.Time
	mu        sync.Mutex
}

func (d *dialLog) seen() []time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]time.Time(nil), d.deadlines...)
}

// hang notes the deadline of the context of the dial, and waits for its end.
func (d *dialLog) hang(ctx context.Context) error {
	deadline, _ := ctx.Deadline()

	d.mu.Lock()
	d.deadlines = append(d.deadlines, deadline)
	d.mu.Unlock()

	<-ctx.Done()

	return fmt.Errorf("dial: %w", ctx.Err())
}

// The FIRST dial of a segment store is cut at the start deadline when that comes before the connect timeout of the
// connection (5 seconds when unset) and the store is reported as an error; the redials after it are bound by the
// connect timeout alone, never by the start deadline.
func TestConnections_StartDeadlineBoundsTheFirstDialOnly(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const (
			startTimeout = time.Second
			retry        = 10 * time.Second
		)

		begin := time.Now()
		log := &dialLog{}

		conns := segmentstore.NewConnections(parseDoc(t), &segmentstore.Options{
			Kinds: testKinds(t), RetryInterval: retry, StartDeadline: begin.Add(startTimeout),
			Dialers: map[string]segmentstore.Dialer{
				connCache: func(ctx context.Context) (segmentstore.Handle, error) { return nil, log.hang(ctx) },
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
		assert.False(t, conns.States()[0].FirstDialPending, "a failed first dial is an outcome")
		require.Len(t, log.seen(), 1)
		assert.Equal(t, begin.Add(startTimeout), log.seen()[0])

		// the redial is bound by the connect timeout only: the context has a deadline, and it is not the start one
		time.Sleep(retry)
		synctest.Wait()

		seen := log.seen()
		require.Len(t, seen, 2)
		assert.NotEqual(t, begin.Add(startTimeout), seen[1])
		assert.True(t, seen[1].After(begin.Add(retry)), "the connect bound of the redial")

		cancel()
		<-done
		require.NoError(t, conns.Shutdown(context.Background()))
	})
}
