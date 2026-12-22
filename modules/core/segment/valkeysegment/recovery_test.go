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

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			begun := time.Now()
			deadline := begun.Add(bound)

			var last error

			attempts := 0

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			for time.Now().Before(deadline) {
				lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "nobody")}

				attempts++

				last = prov.Contains(t.Context(), lookups)
				if last == nil {
					if mode == valkeysegment.PipeliningAuto {
						// no head-of-line blocking: the timeouts closed the connection, so the first lookup after the
						// store answers again is answered on a new one, and none waits for a stuck command
						assert.Equal(t, 1, attempts, "lookups that failed after the store answered again")
					}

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

		//idioms:allow wallclock: measures real wall-clock elapsed duration
		for deadline := time.Now().Add(bound); time.Now().Before(deadline) && !answered; {
			answered = prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) == nil
		}

		require.True(t, answered, "the provider answers again after the silence")
	}

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	for deadline := time.Now().Add(bound); labelled(t, label) > baseline; runtime.Gosched() {
		//idioms:allow wallclock: measures real wall-clock elapsed duration
		if !time.Now().Before(deadline) {
			now := labelled(t, label)
			require.Fail(t, "goroutines did not return to the baseline", "%d now, %d before", now, baseline)
		}
	}
}

// One command that the store never answers, on a store that is otherwise healthy, is the case the connection timeout
// is for. The first lookup ends at its call timeout in both modes. What the second does depends on the mode, and this
// is what an evaluation sees right after: with auto the timeout closes the connection, so once the client has closed it
// (the test waits for that close, not for a time) the second lookup is answered on a new one at the first attempt;
// with always the stuck command still holds the ring of the connection, so the second lookup is queued behind it and
// ends at its own timeout too, until the connection closes about 1.5 times ConnWriteTimeout after the command was
// written. The wait for the connection to close is a bounded loop, not a sleep.
func TestProvider_Lookups_AfterOneStalledCommand(t *testing.T) {
	t.Parallel()

	const (
		connWrite = time.Second
		bound     = 30 * time.Second // far above 1.5 x connWrite: only a connection that never closes reaches it
	)

	tests := []struct {
		name             string
		mode             valkeysegment.Pipelining
		wantSecondQueued bool
	}{
		{name: "auto", mode: valkeysegment.PipeliningAuto, wantSecondQueued: false},
		{name: "always", mode: valkeysegment.PipeliningAlways, wantSecondQueued: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := baseOptions(nil)
			opts.Pipelining = tt.mode
			opts.Timeout = 100 * time.Millisecond
			opts.ConnWriteTimeout = connWrite
			prov := newProvider(t, srv, opts)

			require.NoError(t, prov.Init(context.Background()))

			closed := srv.ClientClosed()
			for len(closed) > 0 {
				<-closed // closes before the stuck command are not the one waited for
			}

			entered := srv.HangOne()
			t.Cleanup(srv.Release)

			first := []segment.Lookup{lk(segBeta, idAlice)}
			err := prov.Contains(t.Context(), first)

			var lookupErr *valkeysegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, valkeysegment.ClassTimeout, lookupErr.Class)
			require.Len(t, entered, 1, "the store held exactly the first command")

			if !tt.wantSecondQueued {
				// auto: the call timeout closes the connection of the stuck command; once the client has closed it,
				// the next lookup is answered on a new one, at the first attempt.
				select {
				case <-closed:
				case <-time.After(bound):
					require.Fail(t, "the client never closed the connection of the stuck command")
				}

				second := []segment.Lookup{lk(segBeta, idAlice)}
				require.NoError(t, prov.Contains(t.Context(), second), "answered on a new connection")
				assert.Equal(t, []segment.State{segment.Member}, states(second))

				return
			}

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			begun := time.Now()
			attempts := 0

			var last error

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			for time.Now().Before(begun.Add(bound)) {
				second := []segment.Lookup{lk(segBeta, idAlice)}

				attempts++

				last = prov.Contains(t.Context(), second)
				if last == nil {
					assert.Equal(t, []segment.State{segment.Member}, states(second))

					break
				}

				require.ErrorAs(t, last, &lookupErr, "a typed failure while the stuck command holds the connection")
				assert.Equal(t, valkeysegment.ClassTimeout, lookupErr.Class)
			}

			require.NoError(t, last, "the connection closed and the lookups were answered again")
			assert.Equal(t, tt.wantSecondQueued, attempts > 1, "lookups that failed behind the stuck command")
			t.Logf("%s: answered again after %d lookups, %s after the stuck command",
				tt.name, attempts, time.Since(begun))
		})
	}
}

// A store that is slow to accept the first connection does not make the first lookup time out: the provider connects
// when it is made (Dial returns once the handshake is done, bounded by the connection timeout of the client), so the
// call timeout starts after the connection is warm. The handshake is held until the test releases it, however long that
// takes: Dial has not returned while the store holds it, and the first lookup after it is answered.
func TestDial_SlowHandshake_DoesNotCostTheFirstLookup(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	entered := srv.HangHandshake()
	t.Cleanup(srv.ReleaseHandshake)

	opts := baseOptions(nil)

	type dialed struct {
		prov *valkeysegment.Provider
		err  error
	}

	done := make(chan dialed, 1)

	go func() {
		prov, err := valkeysegment.Dial(srv.clientOption(), opts)
		done <- dialed{prov: prov, err: err}
	}()

	select {
	case <-entered:
	case <-time.After(cancelBound):
		require.Fail(t, "the store never saw the handshake")
	}

	select {
	case <-done:
		require.Fail(t, "Dial returned while the store held the handshake")
	default:
	}

	srv.ReleaseHandshake()

	res := <-done
	require.NoError(t, res.err)
	t.Cleanup(func() { assert.NoError(t, res.prov.Shutdown(context.Background())) })

	require.NoError(t, res.prov.Init(t.Context()))

	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	require.NoError(t, res.prov.Contains(t.Context(), lookups))
	assert.Equal(t, []segment.State{segment.Member}, states(lookups))
}
