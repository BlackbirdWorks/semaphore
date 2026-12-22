package valkeystore_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// A server that goes silent and then answers again needs no restart: the reads during the silence fail as timeouts,
// and once the server answers, a read succeeds again within a bounded time (the connection of the silent command closes
// after about 1.5 times ConnWriteTimeout, and the reads that waited behind the command go on). The wait is a bounded
// loop, not a sleep.
func TestStore_Get_RecoversWhenTheSilentServerAnswersAgain(t *testing.T) {
	t.Parallel()

	const (
		key   = "flags.yaml"
		bound = 30 * time.Second
	)

	stub := dialtest.StartStub(t, nil, map[string]string{key: "x"})
	gate := make(chan struct{})

	stub.HoldKey(key, func(ctx context.Context) {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	})

	store := storeOn(t, stub.Address(),
		func(o *valkey.ClientOption) { o.ConnWriteTimeout = time.Second },
		func(c *valkeystore.Config) { c.RequestTimeout = 100 * time.Millisecond },
	)

	for range 3 {
		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: limit})

		fetch := new(objectstore.FetchError)
		require.ErrorAs(t, err, &fetch)
		assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason)
	}

	close(gate)

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	begun := time.Now()

	var last error

	for time.Since(begun) < bound {
		var obj objectstore.Object

		obj, last = store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: limit})
		if last == nil {
			assert.NotEmpty(t, obj.ETag)
			t.Logf("read again %s after the server answered", time.Since(begun))

			return
		}
	}

	require.Fail(t, "the store did not recover", "%v", last)
}
