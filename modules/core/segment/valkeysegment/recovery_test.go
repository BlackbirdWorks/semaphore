package valkeysegment_test

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// A store that goes silent and then answers again needs no restart of the provider: every lookup during the silence
// fails as a timeout (never as an answer), and once the store answers the lookups succeed again within a bounded time:
// at once with pipelining auto (the timeout closed the connection), and within about 1.5 times ConnWriteTimeout
// with always (the stuck command leaves the ring when the connection closes). The wait is a bounded loop, not a sleep.
func TestProvider_Lookups_RecoverWhenTheSilentServerAnswersAgain(t *testing.T) {
	t.Parallel()

	const (
		connWrite = time.Second
		bound     = 30 * time.Second // far above 1.5 x connWrite: only a provider that never recovers reaches it
	)

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := baseOptions(nil)
			opts.Pipelining = mode
			opts.Timeout = 100 * time.Millisecond
			opts.ConnWriteTimeout = connWrite
			prov := newProvider(t, srv, opts)

			require.NoError(t, prov.Init(context.Background()))

			srv.Hang()
			t.Cleanup(srv.Release)

			for range 5 {
				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				err := prov.Contains(t.Context(), lookups)

				var lookupErr *valkeysegment.LookupError

				require.ErrorAs(t, err, &lookupErr)
				assert.Equal(t, valkeysegment.ClassTimeout, lookupErr.Class)
				assert.Equal(t, []segment.State{segment.Unknown}, states(lookups), "a silent store never answers")
			}

			srv.Release()

			begun := time.Now()
			deadline := begun.Add(bound)

			var last error

			for time.Now().Before(deadline) {
				lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "nobody")}

				last = prov.Contains(t.Context(), lookups)
				if last == nil {
					assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states(lookups))
					t.Logf("%s: answered again %s after the server was released", mode, time.Since(begun))

					return
				}

				var lookupErr *valkeysegment.LookupError

				require.ErrorAs(t, last, &lookupErr, "a typed failure while it recovers")
			}

			require.Fail(t, "the provider did not recover", "%v", last)
		})
	}
}

// Repeated silences leak nothing: after twenty cycles of a store that goes silent and answers again, the number of
// goroutines is back to what it was with the connection warm. The count is process-wide, so the test is not parallel
// (the parallel tests of the package wait until it ends); the return to the baseline is a bounded loop, not a sleep.
func TestProvider_Lookups_RepeatedSilenceLeavesNoGoroutines(t *testing.T) {
	const (
		cycles = 20
		bound  = 30 * time.Second
	)

	srv := loaded(t)
	opts := baseOptions(nil)
	opts.Pipelining = valkeysegment.PipeliningAuto
	opts.Timeout = 100 * time.Millisecond
	opts.ConnWriteTimeout = time.Second
	prov := newProvider(t, srv, opts)

	require.NoError(t, prov.Init(context.Background()))
	require.NoError(t, prov.Contains(t.Context(), []segment.Lookup{lk(segBeta, idAlice)}), "the connection is warm")

	baseline := runtime.NumGoroutine()

	for range cycles {
		srv.Hang()

		var lookupErr *valkeysegment.LookupError

		require.ErrorAs(t, prov.Contains(t.Context(), []segment.Lookup{lk(segBeta, idAlice)}), &lookupErr)
		assert.Equal(t, valkeysegment.ClassTimeout, lookupErr.Class)

		srv.Release()

		answered := false

		for deadline := time.Now().Add(bound); time.Now().Before(deadline) && !answered; {
			answered = prov.Contains(t.Context(), []segment.Lookup{lk(segBeta, idAlice)}) == nil
		}

		require.True(t, answered, "the provider answers again after the silence")
	}

	for deadline := time.Now().Add(bound); runtime.NumGoroutine() > baseline; {
		if !time.Now().Before(deadline) {
			require.Fail(t, "goroutines did not return to the baseline", "%d now, %d before", runtime.NumGoroutine(), baseline)
		}

		runtime.Gosched()
	}
}
