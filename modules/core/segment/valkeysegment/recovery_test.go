package valkeysegment_test

import (
	"context"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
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

// labelled counts the goroutines that carry the pprof label of this test. A goroutine made by a labelled one carries
// the label too, so the count is the goroutines of the client of this test alone, whatever the other tests run.
func labelled(tb testing.TB, label string) int {
	tb.Helper()

	var dump strings.Builder

	require.NoError(tb, pprof.Lookup("goroutine").WriteTo(&dump, 1))

	count := 0

	lines := strings.Split(dump.String(), "\n")
	for i, line := range lines {
		group, _, found := strings.Cut(line, " @ ")
		if !found || i+1 >= len(lines) || !strings.Contains(lines[i+1], label) {
			continue
		}

		n, err := strconv.Atoi(group)
		require.NoError(tb, err)

		count += n
	}

	return count
}

// Repeated silences leak nothing: after twenty cycles of a store that goes silent and answers again, the goroutines of
// the client are back to what they were with the connection warm. The goroutines are counted by a pprof label, so the
// other tests of the package do not disturb the count; the return to the baseline is a bounded loop, not a sleep.
func TestProvider_Lookups_RepeatedSilenceLeavesNoGoroutines(t *testing.T) {
	t.Parallel()

	const (
		cycles = 20
		bound  = 30 * time.Second
		label  = "silence-goroutines-test"
	)

	// the label goes to every goroutine the client starts from here on
	ctx := pprof.WithLabels(t.Context(), pprof.Labels(label, "on"))
	pprof.SetGoroutineLabels(ctx)

	defer pprof.SetGoroutineLabels(context.Background())

	srv := loaded(t)
	opts := baseOptions(nil)
	opts.Pipelining = valkeysegment.PipeliningAuto
	opts.Timeout = 100 * time.Millisecond
	opts.ConnWriteTimeout = time.Second
	prov := newProvider(t, srv, opts)

	require.NoError(t, prov.Init(ctx))
	require.NoError(t, prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}), "the connection is warm")

	baseline := labelled(t, label)
	require.Positive(t, baseline, "the label reaches the goroutines of the client")

	for range cycles {
		srv.Hang()

		var lookupErr *valkeysegment.LookupError

		require.ErrorAs(t, prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}), &lookupErr)
		assert.Equal(t, valkeysegment.ClassTimeout, lookupErr.Class)

		srv.Release()

		answered := false

		for deadline := time.Now().Add(bound); time.Now().Before(deadline) && !answered; {
			answered = prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) == nil
		}

		require.True(t, answered, "the provider answers again after the silence")
	}

	for deadline := time.Now().Add(bound); labelled(t, label) > baseline; runtime.Gosched() {
		if !time.Now().Before(deadline) {
			now := labelled(t, label)
			require.Fail(t, "goroutines did not return to the baseline", "%d now, %d before", now, baseline)
		}
	}
}
