package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// reconnectRig is a store whose connections open slowly once it has cut the first one: the dial takes handshake, as a
// TLS login to a managed store does, and ends when its context does.
type reconnectRig struct {
	srv       *stubServer
	clientOpt *valkey.ClientOption
	slow      atomic.Bool
	dials     atomic.Int64
	// refuse is the number of dials, while slow, that fail at once; connected is the number of dials that went through.
	refuse    atomic.Int64
	connected atomic.Int64
}

// gateWriter is the output of a logger that holds the first line of a reconnect ("opening the lost connection again")
// until release is closed, and tells when it holds it: the reconnect is then between its start and its first command.
type gateWriter struct {
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func newReconnectRig(tb testing.TB, handshake time.Duration) *reconnectRig {
	tb.Helper()

	rig := &reconnectRig{srv: newInMemoryStubServer(tb)}
	rig.srv.setMembers(keyBeta, idAlice, idCarol)
	rig.srv.setKey(flagPrefix + idAlice)

	rig.clientOpt = rig.srv.clientOption()
	dial := rig.clientOpt.DialCtxFn

	rig.clientOpt.DialCtxFn = func(
		ctx context.Context, addr string, dialer *net.Dialer, cfg *tls.Config,
	) (net.Conn, error) {
		rig.dials.Add(1)

		if rig.slow.Load() {
			if rig.refuse.Add(-1) >= 0 {
				return nil, fmt.Errorf("dial: %w", net.ErrClosed)
			}

			select {
			case <-time.After(handshake):
			case <-ctx.Done():
				return nil, fmt.Errorf("handshake: %w", ctx.Err())
			}
		}

		conn, err := dial(ctx, addr, dialer, cfg)
		if err == nil {
			rig.connected.Add(1)
		}

		return conn, err
	}

	return rig
}

// A connection that is cut under traffic comes back whatever the lookup timeout. valkey-go opens a lost connection in
// the first call that needs it, under the context of that call, so with a lookup timeout shorter than the handshake
// every lookup used to cancel the dial and the store stayed down for ever although it was up. The rows run the call
// path of the relay (a client made apart and given to New) and of Dial, in every pipelining mode, with and without
// the transaction (which sends the call to a pooled connection).
func TestProvider_Contains_AConnectionCutUnderTrafficComesBackUnderATightTimeout(t *testing.T) {
	t.Parallel()

	const (
		lookupBound = 10 * time.Millisecond
		handshake   = 3 * lookupBound
		every       = 2 * time.Millisecond // 500 lookups a second
		window      = 2 * time.Second
	)

	type want struct {
		answeredWithin time.Duration
		maxLatency     time.Duration
		maxDials       int64
	}

	wantAll := want{answeredWithin: 4 * handshake, maxLatency: lookupBound, maxDials: 6}

	tests := []struct {
		name       string
		pipelining valkeysegment.Pipelining
		atomic     bool
		owned      bool
		want       want
	}{
		{name: "dial always", pipelining: valkeysegment.PipeliningAlways, owned: true, want: wantAll},
		{
			name: "dial always atomic", pipelining: valkeysegment.PipeliningAlways, atomic: true, owned: true,
			want: wantAll,
		},
		{name: "dial auto", pipelining: valkeysegment.PipeliningAuto, owned: true, want: wantAll},
		{
			name: "dial auto atomic", pipelining: valkeysegment.PipeliningAuto, atomic: true, owned: true,
			want: wantAll,
		},
		{name: "dial default", owned: true, want: wantAll},
		{name: "new always", pipelining: valkeysegment.PipeliningAlways, want: wantAll},
		{name: "new always atomic", pipelining: valkeysegment.PipeliningAlways, atomic: true, want: wantAll},
		{name: "new auto", pipelining: valkeysegment.PipeliningAuto, want: wantAll},
		{name: "new auto atomic", pipelining: valkeysegment.PipeliningAuto, atomic: true, want: wantAll},
		{name: "new default", want: wantAll},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newReconnectRig(t, handshake)
				opts := baseOptions(nil)
				opts.Atomic = &tt.atomic
				opts.Pipelining = tt.pipelining
				opts.Timeout = lookupBound

				var prov *valkeysegment.Provider

				if tt.owned {
					var err error

					prov, err = valkeysegment.Dial(rig.clientOpt, opts)
					require.NoError(t, err)
				} else {
					client, err := valkey.NewClient(valkeysegment.ClientOption(rig.clientOpt, opts))
					require.NoError(t, err)

					defer client.Close()

					prov, err = valkeysegment.New(client, opts)
					require.NoError(t, err)
				}

				ask := func() (segment.State, time.Duration) {
					lookups := []segment.Lookup{lk(segBeta, idAlice)}
					started := time.Now()
					//nolint:errcheck // test checks state or concurrency; return error not under test
					_ = prov.Contains(t.Context(), lookups)

					return lookups[0].State, time.Since(started)
				}

				got, _ := ask()
				require.Equal(t, segment.Member, got, "the connection is warm")

				rig.srv.Fail()
				ask() // the store drops the connection at this command
				rig.srv.Heal()
				rig.slow.Store(true)
				before := rig.dials.Load()

				var (
					slowest  time.Duration
					answered time.Duration
				)

				begun := time.Now()

				for time.Since(begun) < window && answered == 0 {
					state, took := ask()
					slowest = max(slowest, took)

					if state == segment.Member {
						answered = time.Since(begun)
					}

					time.Sleep(every)
				}

				assert.Positive(t, answered, "the lookups answer again once the store accepts a connection")
				assert.LessOrEqual(t, answered, tt.want.answeredWithin)
				assert.LessOrEqual(t, slowest, tt.want.maxLatency, "no lookup is held past its bound")
				assert.LessOrEqual(t, rig.dials.Load()-before, tt.want.maxDials, "the dials are few")

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}

// A reconnect that is still opening the connection when the provider shuts down ends with it: Shutdown does not wait
// for the connect timeout, and nothing of the provider or its client is left running (the bubble of synctest fails
// the test for a goroutine that outlives it).
func TestProvider_Shutdown_EndsTheReconnectInFlight(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		owned bool
	}{
		{name: "dial", owned: true},
		{name: "new"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newReconnectRig(t, time.Hour)
				opts := baseOptions(nil)
				opts.Timeout = 10 * time.Millisecond
				opts.ConnectTimeout = time.Hour

				var prov *valkeysegment.Provider

				if tt.owned {
					var err error

					prov, err = valkeysegment.Dial(rig.clientOpt, opts)
					require.NoError(t, err)
				} else {
					client, err := valkey.NewClient(valkeysegment.ClientOption(rig.clientOpt, opts))
					require.NoError(t, err)

					defer client.Close()

					prov, err = valkeysegment.New(client, opts)
					require.NoError(t, err)
				}

				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				require.NoError(t, prov.Contains(t.Context(), lookups))

				rig.srv.Fail()

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups)

				rig.srv.Heal()
				rig.slow.Store(true)

				for range 3 { // two failures in a row start the reconnect, which waits for a dial that takes an hour
					//nolint:errcheck // test checks state or concurrency; return error not under test
					_ = prov.Contains(t.Context(), lookups)
				}

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()

				assert.NoError(t, prov.Shutdown(ctx))
			})
		})
	}
}

// A caller that gives up while a reconnect runs is told so: the lookup ends as cancelled by the deadline of the caller,
// not as a timeout of the store, and starts no dial of its own.
func TestProvider_Contains_ACallerThatLeavesDuringAReconnectEndsAsCancelled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newReconnectRig(t, time.Hour)
		opts := baseOptions(nil)
		opts.Timeout = 10 * time.Millisecond
		opts.ConnectTimeout = time.Hour

		prov, err := valkeysegment.Dial(rig.clientOpt, opts)
		require.NoError(t, err)

		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		require.NoError(t, prov.Contains(t.Context(), lookups))

		rig.srv.Fail()

		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(t.Context(), lookups)

		rig.srv.Heal()
		rig.slow.Store(true)

		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(t.Context(), lookups) // the second failure in a row starts the reconnect

		caller, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()

		var lookupErr *valkeysegment.LookupError

		require.ErrorAs(t, prov.Contains(caller, lookups), &lookupErr)
		assert.Equal(t, valkeysegment.ClassCanceled, lookupErr.Class)

		require.NoError(t, prov.Shutdown(context.Background()))
	})
}

// A reconnect that fails is made again until it connects or its time is up: a lookup that started the dial that the
// reconnect joins can end it with its own, shorter deadline, and when the lookups have stopped (an open breaker holds
// them back) nobody else would make the next try.
func TestProvider_Contains_AReconnectThatFailsIsRepeatedUntilItConnects(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rig := newReconnectRig(t, 3*time.Millisecond)
		opts := baseOptions(nil)
		opts.Timeout = 10 * time.Millisecond
		opts.ConnectTimeout = time.Minute

		prov, err := valkeysegment.Dial(rig.clientOpt, opts)
		require.NoError(t, err)

		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		require.NoError(t, prov.Contains(t.Context(), lookups))

		rig.srv.Fail()

		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(t.Context(), lookups)

		rig.srv.Heal()
		rig.slow.Store(true)
		rig.refuse.Store(3) // the dial of each of the two lookups, and the first dial of the reconnect, fail at once

		before := rig.connected.Load()

		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(t.Context(), lookups)
		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(t.Context(), lookups) // the second failure in a row starts the reconnect

		time.Sleep(10 * time.Second) // no lookup after this: the reconnect alone must connect

		assert.Greater(t, rig.connected.Load(), before, "the reconnect repeated itself until the store accepted it")

		require.NoError(t, prov.Shutdown(context.Background()))
	})
}

// Every call of the provider that sends a command stays off the connection that a reconnect is opening, not only the
// lookups: valkey-go lets one dial run at a time and a command that needs the connection waits for that dial, whatever
// its own context says, so a snapshot read or a probe that went on would hold its caller for as long as the reconnect
// takes (up to the connect timeout) or, as the first caller, end the dial at its own deadline. Each call ends within
// its bound as a timeout and starts no dial.
func TestProvider_Reconnect_HoldsEveryCallKindOffTheConnection(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Millisecond

	type want struct {
		timeout bool
		within  bool
		dials   int64
	}

	wantHeld := want{timeout: true, within: true}

	tests := []struct {
		call func(ctx context.Context, prov *valkeysegment.Provider) error
		name string
		want want
		// denyMeta makes the user refuse HMGET at Init, so that RefreshMeta tries the read again (the re-probe)
		denyMeta bool
	}{
		{
			name: "metadata re-probe after a denial", denyMeta: true, want: want{within: true},
			call: func(ctx context.Context, prov *valkeysegment.Provider) error { return prov.RefreshMeta(ctx) },
		},
		{name: "size", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			_, err := prov.Size(ctx, segBeta)

			return fmt.Errorf("size: %w", err)
		}, want: wantHeld},
		{name: "version", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			_, err := prov.Version(ctx, segBeta)

			return fmt.Errorf("version: %w", err)
		}, want: wantHeld},
		{name: "members", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			for _, err := range prov.Members(ctx, segBeta) {
				if err != nil {
					return err
				}
			}

			return nil
		}, want: wantHeld},
		{name: "exists call", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			_, err := prov.Exists(ctx, []string{segBeta})

			return fmt.Errorf("exists: %w", err)
		}, want: wantHeld},
		{name: "refresh metadata", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			return prov.RefreshMeta(ctx)
		}, want: wantHeld},
		{name: "init call", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			return prov.Init(ctx)
		}, want: wantHeld},
		{name: "contains", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
		}, want: wantHeld},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newReconnectRig(t, time.Hour)
				clk := &stepClock{}
				clk.at(0)

				opts := baseOptions(nil)
				opts.Now = clk.Now
				opts.Timeout = bound
				opts.ConnectTimeout = time.Hour
				opts.Segments[segBeta] = valkeysegment.SegmentOptions{
					Key: keyBeta, Snapshot: true, VersionKey: "ver:beta",
				}
				opts.Segments[segGhost] = valkeysegment.SegmentOptions{Key: keyGhost, MetaVersion: true}

				if tt.denyMeta {
					rig.srv.refuseWith("hmget", replyNoPermHMGet)
				}

				prov, err := valkeysegment.Dial(rig.clientOpt, opts)
				require.NoError(t, err)

				if tt.denyMeta {
					require.NoError(t, prov.Init(t.Context()))
					require.True(t, prov.Status().MetadataDenied, "Init found the denial")
					rig.srv.refuse("")      // the user may read again: the re-probe would be answered
					clk.at(2 * time.Minute) // the time of the next try has come
				}

				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				require.NoError(t, prov.Contains(t.Context(), lookups))

				rig.srv.Fail()

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups)

				rig.srv.Heal()
				rig.slow.Store(true)

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups)
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups) // the second failure in a row starts the reconnect

				synctest.Wait() // the reconnect is in its dial, which takes an hour

				before := rig.dials.Load()
				started := time.Now()
				callErr := tt.call(t.Context(), prov)

				var lookupErr *valkeysegment.LookupError

				got := want{
					timeout: errors.Is(callErr, context.DeadlineExceeded) ||
						errors.As(callErr, &lookupErr) && lookupErr.Class == valkeysegment.ClassTimeout,
					within: time.Since(started) <= bound,
					dials:  rig.dials.Load() - before,
				}
				assert.Equal(t, tt.want, got)

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}

// A reconnect starts at most one at a time and at least a gap after the last one ended, however many calls fail at
// once: two calls that fail together start one, and a call that fails right after a reconnect ended starts none until
// the gap has passed (a store that refuses at once is tried about four times a second, not once for each lookup).
func TestProvider_Contains_ReconnectsAreOneAtATimeAndAGapApart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			bound   = 10 * time.Millisecond
			connect = 20 * time.Millisecond
		)

		rig := newReconnectRig(t, time.Hour)
		opts := baseOptions(nil)
		opts.Timeout = bound
		opts.ConnectTimeout = connect

		prov, err := valkeysegment.Dial(rig.clientOpt, opts)
		require.NoError(t, err)

		ask := func() {
			//nolint:errcheck // test checks state or concurrency; return error not under test
			_ = prov.Contains(t.Context(), []segment.Lookup{lk(segBeta, idAlice)})
		}

		ask()
		rig.srv.Fail()
		ask()
		rig.srv.Heal()
		rig.slow.Store(true) // the store accepts connections, but the handshake never ends in time

		// two calls that fail together: the second failure in a row of each starts a reconnect, one claim wins
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { ask(); ask() })
		}

		wg.Wait()
		synctest.Wait()
		assert.Equal(t, uint64(1), prov.Reconnects().Started, "two claimants start one reconnect")

		time.Sleep(connect) // the reconnect ends at the connect timeout
		synctest.Wait()
		require.Equal(t, uint64(1), prov.Reconnects().Failed)

		ask()
		ask()
		synctest.Wait()
		assert.Equal(t, uint64(1), prov.Reconnects().Started, "no reconnect inside the gap that follows one")

		time.Sleep(300 * time.Millisecond) // the gap is 250 ms
		ask()
		ask()
		synctest.Wait()
		assert.Equal(t, uint64(2), prov.Reconnects().Started, "the next reconnect starts when the gap has passed")

		require.NoError(t, prov.Shutdown(context.Background()))
	})
}

// A lookup that was in flight when Shutdown began and then fails for a store that does not answer starts no reconnect:
// after Shutdown nothing is opened again, and Shutdown returns without a goroutine left behind.
func TestProvider_Shutdown_AFailingCallInFlightStartsNoReconnect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		owned bool
	}{
		{name: "dial", owned: true},
		{name: "new"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newReconnectRig(t, time.Millisecond)
				opts := baseOptions(nil)
				opts.Timeout = 10 * time.Millisecond
				opts.ConnectTimeout = time.Hour

				var prov *valkeysegment.Provider

				if tt.owned {
					var err error

					prov, err = valkeysegment.Dial(rig.clientOpt, opts)
					require.NoError(t, err)
				} else {
					client, err := valkey.NewClient(valkeysegment.ClientOption(rig.clientOpt, opts))
					require.NoError(t, err)

					defer client.Close()

					prov, err = valkeysegment.New(client, opts)
					require.NoError(t, err)
				}

				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				require.NoError(t, prov.Contains(t.Context(), lookups))

				rig.srv.Fail() // the first failure of the streak

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups)

				rig.srv.Heal()

				entered := rig.srv.Hang() // the second one will be a call that the store never answers
				called := make(chan error, 1)

				go func() { called <- prov.Contains(t.Context(), lookups) }()

				<-entered

				shut := make(chan error, 1)

				go func() { shut <- prov.Shutdown(context.Background()) }()

				synctest.Wait() // Shutdown has begun and waits for the call in flight

				time.Sleep(time.Second) // the call ends at its timeout, after Shutdown began

				rig.srv.Release()

				require.Error(t, <-called)
				require.NoError(t, <-shut)
				assert.Zero(t, prov.Reconnects().Started, "no reconnect starts after Shutdown began")
			})
		})
	}
}

func (w *gateWriter) Write(line []byte) (int, error) {
	if strings.Contains(string(line), "opening the lost connection again") {
		w.once.Do(func() { close(w.reached) })
		<-w.release
	}

	return len(line), nil
}

// A reconnect that has started when Shutdown begins sends no command and opens no connection: it ends at once, counted
// as a reconnect that did not open the connection, and Shutdown returns. The reconnect is held at its first log line,
// which comes after it started and before its first command.
func TestProvider_Shutdown_AReconnectThatHasStartedSendsNothing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		gate := &gateWriter{reached: make(chan struct{}), release: make(chan struct{})}

		rig := newReconnectRig(t, time.Hour)
		opts := baseOptions(nil)
		opts.Timeout = 10 * time.Millisecond
		opts.ConnectTimeout = time.Hour
		opts.Logger = slog.New(slog.NewTextHandler(gate, nil))

		prov, err := valkeysegment.Dial(rig.clientOpt, opts)
		require.NoError(t, err)

		ask := func() {
			//nolint:errcheck // test checks state or concurrency; return error not under test
			_ = prov.Contains(t.Context(), []segment.Lookup{lk(segBeta, idAlice)})
		}

		ask()
		rig.srv.Fail()
		ask()
		rig.srv.Heal()
		rig.slow.Store(true)
		ask()
		ask() // the second failure in a row starts the reconnect

		<-gate.reached
		require.Equal(t, uint64(1), prov.Reconnects().Started)

		shut := make(chan error, 1)

		go func() { shut <- prov.Shutdown(context.Background()) }()

		synctest.Wait() // Shutdown has begun and waits for the reconnect

		dials := rig.dials.Load()

		close(gate.release)
		require.NoError(t, <-shut)

		assert.Equal(t, dials, rig.dials.Load(), "no connection is opened after Shutdown began")

		want := segment.Reconnects{Started: 1, Failed: 1}
		assert.Equal(t, want, prov.Reconnects(), "the reconnect ended without a connection")
	})
}
