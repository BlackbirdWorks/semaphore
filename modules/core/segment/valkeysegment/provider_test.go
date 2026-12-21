package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	replyOne        = ":1\r\n"
	segBeta         = "beta"
	segGhost        = "ghost"
	keyGhost        = "seg:{ghost}"
	segFlags        = "flags"
	keyBeta         = "seg:{beta}"
	flagPrefix      = "flag:"
	idAlice         = "alice"
	idCarol         = "carol"
	msgInitProtocol = "valkey segment: init failed: valkey segment: unexpected reply"
	segNope         = "nope"
	msgProtocol2    = "valkey segment: protocol: 2 of 2 lookups failed"
	callTimeout     = 5 * time.Second
)

const (
	nameKeysLayout = "keys layout"
	shutdownBound  = 5 * time.Second
	// conformTimeout is the call timeout of the conformance run. PipeliningAuto sees the cancel of a caller only when
	// the deadline of the call passes (see Pipelining), so the case that cancels a held call ends by this timeout: it
	// must stay under the bound of the suite, and be far above the time that a starved machine needs to answer a
	// lookup of the stub. The default of 100 ms is a real-time race for that answer.
	conformTimeout = 2 * time.Second
)

type initWant struct {
	smis      int
	exists    int
	readyFlag bool
}

// stubRacer makes a set of the stub server appear when the first command of a lookup has been served or queued.
type stubRacer struct{ srv *stubServer }

func lk(seg, id string) segment.Lookup { return segment.Lookup{Segment: seg, ID: id} }

func states(lookups []segment.Lookup) []segment.State {
	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

// loaded is a stub server that holds the set beta (alice, carol) and the member key flag:alice.
func loaded(tb testing.TB) *stubServer {
	tb.Helper()

	srv := newStubServer(tb)
	srv.setMembers(keyBeta, idAlice, idCarol)
	srv.setKey(flagPrefix + idAlice)

	return srv
}

// baseOptions are the options of the tests that script the two-command form (EXISTS, then SMISMEMBER): the atomic
// check is off. atomicOptions are the defaults.
func baseOptions(counters *valkeysegment.Counters) *valkeysegment.Options {
	opts := atomicOptions(counters)
	opts.Atomic = new(false)

	return opts
}

func atomicOptions(counters *valkeysegment.Counters) *valkeysegment.Options {
	opts := &valkeysegment.Options{
		MissingKey: valkeysegment.MissingUnknown,
		Timeout:    callTimeout,
		Segments: map[string]valkeysegment.SegmentOptions{
			segBeta:  {Key: keyBeta},
			segGhost: {Key: keyGhost},
			segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix},
		},
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	}

	if counters != nil { // a nil *Counters in the interface would not be a nil Observer
		opts.Observer = counters
	}

	return opts
}

func newProvider(tb testing.TB, srv *stubServer, opts *valkeysegment.Options) *valkeysegment.Provider {
	tb.Helper()

	prov, err := valkeysegment.Dial(srv.clientOption(), opts)
	require.NoError(tb, err)
	tb.Cleanup(func() {
		srv.Release()

		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		assert.NoError(tb, prov.Shutdown(ctx))
	})

	return prov
}

func TestContains(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", valkeysegment.DefaultMaxIDBytes+1)

	tests := []struct {
		name          string
		opts          func(*valkeysegment.Options)
		lookups       []segment.Lookup
		wantStates    []segment.State
		wantAnswered  uint64
		wantOversized uint64
		wantReady     bool
	}{
		{
			name:         "member and not member",
			lookups:      []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed"), lk(segBeta, idCarol)},
			wantStates:   []segment.State{segment.Member, segment.NotMember, segment.Member},
			wantAnswered: 3,
			wantReady:    true,
		},
		{
			name:         "missing set key is unknown",
			lookups:      []segment.Lookup{lk(segGhost, idAlice)},
			wantStates:   []segment.State{segment.Unknown},
			wantAnswered: 0,
			wantReady:    true,
		},
		{
			name:         "missing set key is not member on request",
			opts:         func(o *valkeysegment.Options) { o.MissingKey = valkeysegment.MissingNotMember },
			lookups:      []segment.Lookup{lk(segGhost, idAlice), lk(segBeta, idAlice)},
			wantStates:   []segment.State{segment.NotMember, segment.Member},
			wantAnswered: 2,
			wantReady:    true,
		},
		{
			name:         nameKeysLayout,
			lookups:      []segment.Lookup{lk(segFlags, idAlice), lk(segFlags, "zed"), lk(segFlags, "")},
			wantStates:   []segment.State{segment.Member, segment.NotMember, segment.Unknown},
			wantAnswered: 2,
			wantReady:    true,
		},
		{
			name:         "unknown segment is never sent",
			lookups:      []segment.Lookup{lk(segNope, idAlice), lk(segBeta, idAlice)},
			wantStates:   []segment.State{segment.Unknown, segment.Member},
			wantAnswered: 1,
			wantReady:    true,
		},
		{
			name:          "an over-long id stays unknown and is counted",
			lookups:       []segment.Lookup{lk(segBeta, long), lk(segFlags, long), lk(segBeta, idAlice)},
			wantStates:    []segment.State{segment.Unknown, segment.Unknown, segment.Member},
			wantAnswered:  1,
			wantReady:     true,
			wantOversized: 2,
		},
		{
			name:         "an id of exactly the limit is looked up",
			lookups:      []segment.Lookup{lk(segBeta, strings.Repeat("x", valkeysegment.DefaultMaxIDBytes))},
			wantStates:   []segment.State{segment.NotMember},
			wantAnswered: 1,
			wantReady:    true,
		},
		{
			name: "set and keys in one call keep their positions",
			lookups: []segment.Lookup{
				lk(segFlags, idAlice),
				lk(segBeta, idCarol),
				lk(segBeta, "x"),
				lk(segFlags, idCarol),
			},
			wantStates:   []segment.State{segment.Member, segment.Member, segment.NotMember, segment.NotMember},
			wantAnswered: 4,
			wantReady:    true,
		},
		{
			name:         "a prefilled state does not survive",
			lookups:      []segment.Lookup{{Segment: "nope", ID: idAlice, State: segment.Member}},
			wantStates:   []segment.State{segment.Unknown},
			wantAnswered: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			counters := &valkeysegment.Counters{}
			opts := baseOptions(counters)

			if tt.opts != nil {
				tt.opts(opts)
			}

			prov := newProvider(t, srv, opts)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))

			stats := counters.Snapshot()
			assert.Equal(t, tt.wantAnswered, stats.Answered)
			assert.Equal(t, tt.wantOversized, stats.Oversized)
			assert.Equal(t, uint64(len(tt.lookups))-tt.wantAnswered, stats.Unknown)
			assert.Empty(t, stats.Failures)
			assert.Equal(t, valkeysegment.Status{Ready: tt.wantReady}, prov.Status())
			assert.Equal(t, segment.Health{Ready: tt.wantReady}, prov.Health())
		})
	}
}

func TestContainsSplitsLargeSets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		total        int
		wantCommands int
	}{
		{name: "exactly the limit is one command", total: valkeysegment.MaxIDsPerCommand, wantCommands: 1},
		{name: "one over the limit is two", total: valkeysegment.MaxIDsPerCommand + 1, wantCommands: 2},
		{name: "several commands", total: 2*valkeysegment.MaxIDsPerCommand + 500, wantCommands: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			members := make([]string, 0, tt.total/2)
			lookups := make([]segment.Lookup, tt.total)
			want := make([]segment.State, tt.total)

			for i := range tt.total {
				id := "m" + strconv.Itoa(i)
				lookups[i] = lk(segBeta, id)
				want[i] = segment.NotMember

				if i%2 == 0 {
					members = append(members, id)
					want[i] = segment.Member
				}
			}

			srv.setMembers(keyBeta, members...)

			prov := newProvider(t, srv, baseOptions(nil))

			require.NoError(t, prov.Init(context.Background())) // the first use of a connection writes its own setup

			before := srv.writes.Load()
			existsBefore := srv.count("exists")
			smisBefore := srv.count("smismember")

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, want, states(lookups))
			assert.Equal(t, tt.wantCommands, srv.count("smismember")-smisBefore, "ids per command are capped")
			assert.Equal(t, tt.wantCommands, srv.count("exists")-existsBefore, "one key check for each command")
			assert.Equal(t, int64(1), srv.writes.Load()-before, "all the commands of the call are one write")
		})
	}
}

func TestContainsIsOneRoundTrip(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	counters := &valkeysegment.Counters{}
	prov := newProvider(t, srv, baseOptions(counters))

	require.NoError(t, prov.Init(context.Background())) // the first use of a connection writes its own setup

	before := srv.writes.Load()
	existsBefore := srv.count("exists")
	smisBefore := srv.count("smismember")
	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice), lk(segFlags, "zed"), lk(segGhost, idAlice)}

	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, int64(1), srv.writes.Load()-before, "one write for the whole call")
	assert.Equal(t, 2, srv.count("smismember")-smisBefore)
	assert.Equal(t, 4, srv.count("exists")-existsBefore, "two key checks of the sets and two member keys")
	assert.Equal(t, uint64(1), counters.Snapshot().RoundTrips)
}

func TestContainsEmptyAndClosed(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	counters := &valkeysegment.Counters{}
	prov := newProvider(t, srv, baseOptions(counters))

	require.NoError(t, prov.Contains(context.Background(), nil))
	assert.Equal(t, uint64(0), counters.Snapshot().Calls, "an empty call is not observed")

	ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
	defer cancel()

	require.NoError(t, prov.Shutdown(ctx))
	require.NoError(t, prov.Shutdown(ctx), "a second Shutdown is a no-op")

	lookups := []segment.Lookup{{Segment: segBeta, ID: idAlice, State: segment.Member}}

	require.ErrorIs(t, prov.Contains(context.Background(), lookups), valkeysegment.ErrClosed)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	require.ErrorIs(t, prov.Init(context.Background()), valkeysegment.ErrClosed)

	_, err := prov.Exists(context.Background(), []string{segBeta})
	require.ErrorIs(t, err, valkeysegment.ErrClosed)
	assert.Equal(t, valkeysegment.Status{Closed: true}, prov.Status())
	assert.Equal(t, uint64(0), counters.Snapshot().Calls)
}

func TestContainsFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange     func(*stubServer)
		wantSentry  error
		name        string
		wantMessage string
		lookups     []segment.Lookup
		wantStates  []segment.State
		wantFailed  int
		wantClass   valkeysegment.Class
	}{
		{
			name:        "server down",
			arrange:     func(s *stubServer) { s.Fail() },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   valkeysegment.ClassUnavailable,
			wantSentry:  valkeysegment.ErrUnavailable,
			wantFailed:  2,
			wantMessage: "valkey segment: unavailable: 2 of 2 lookups failed",
		},
		{
			name:        "one segment answers an error",
			arrange:     func(s *stubServer) { s.FailSegment("flag:") },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice), lk(segFlags, "zed")},
			wantStates:  []segment.State{segment.Member, segment.Unknown, segment.Unknown},
			wantClass:   valkeysegment.ClassServer,
			wantSentry:  valkeysegment.ErrServer,
			wantFailed:  2,
			wantMessage: "valkey segment: server: 2 of 3 lookups failed",
		},
		{
			name:        "the key check of a set fails",
			arrange:     func(s *stubServer) { s.refuse("exists") },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   valkeysegment.ClassServer,
			wantSentry:  valkeysegment.ErrServer,
			wantFailed:  1,
			wantMessage: "valkey segment: server: 1 of 2 lookups failed",
		},
		{
			name:        "a reply of the wrong type",
			arrange:     func(s *stubServer) { s.answer(replyOK) },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   valkeysegment.ClassProtocol,
			wantSentry:  valkeysegment.ErrProtocol,
			wantFailed:  2,
			wantMessage: msgProtocol2,
		},
		{
			name:        "a count that is not 0 or 1",
			arrange:     func(s *stubServer) { s.answer(":7\r\n") },
			lookups:     []segment.Lookup{lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   valkeysegment.ClassProtocol,
			wantSentry:  valkeysegment.ErrProtocol,
			wantFailed:  1,
			wantMessage: "valkey segment: protocol: 1 of 1 lookups failed",
		},
		{
			name:        "a list with a value that is not 0 or 1",
			arrange:     func(s *stubServer) { s.answer("*2\r\n:7\r\n:1\r\n") },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idCarol)},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   valkeysegment.ClassProtocol,
			wantSentry:  valkeysegment.ErrProtocol,
			wantFailed:  2,
			wantMessage: msgProtocol2,
		},
		{
			name:        "a list of the wrong length",
			arrange:     func(s *stubServer) { s.answer(replyOneIn) },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idCarol)},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   valkeysegment.ClassProtocol,
			wantSentry:  valkeysegment.ErrProtocol,
			wantFailed:  2,
			wantMessage: msgProtocol2,
		},
		{
			name:        "a stream that does not parse",
			arrange:     func(s *stubServer) { s.answer("?garbage\r\n") },
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   valkeysegment.ClassProtocol,
			wantSentry:  valkeysegment.ErrProtocol,
			wantFailed:  2,
			wantMessage: msgProtocol2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			counters := &valkeysegment.Counters{}
			prov := newProvider(t, srv, baseOptions(counters))

			tt.arrange(srv)

			err := prov.Contains(context.Background(), tt.lookups)

			var lerr *valkeysegment.LookupError

			require.ErrorAs(t, err, &lerr)
			require.ErrorIs(t, err, tt.wantSentry)
			assert.Equal(t, tt.wantClass, lerr.Class)
			assert.Equal(t, tt.wantFailed, lerr.Failed)
			assert.Equal(t, len(tt.lookups), lerr.Total)
			assert.Equal(t, tt.wantMessage, err.Error())
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, map[string]uint64{tt.wantClass.String(): 1}, counters.Snapshot().Failures)
			assert.Equal(t, valkeysegment.Status{LastFailure: tt.wantClass}, prov.Status())
			assert.Equal(t, segment.Health{Failure: tt.wantClass.String()}, prov.Health())
		})
	}
}

func TestContainsRecoversAfterFailure(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	prov := newProvider(t, srv, baseOptions(nil))
	srv.Fail()

	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	require.ErrorIs(t, prov.Contains(context.Background(), lookups), valkeysegment.ErrUnavailable)

	srv.Heal()

	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, []segment.State{segment.Member}, states(lookups))
	assert.Equal(t, valkeysegment.Status{Ready: true}, prov.Status())
}

func TestContainsContext(t *testing.T) {
	t.Parallel()

	t.Run("a context that ended before is not sent", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		prov := newProvider(t, srv, baseOptions(nil))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		err := prov.Contains(ctx, lookups)

		require.ErrorIs(t, err, valkeysegment.ErrCanceled)
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
		assert.Equal(t, 0, srv.count("smismember"))
	})

	t.Run("the call timeout ends a hung call", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		opts := baseOptions(nil)
		opts.Timeout = 100 * time.Millisecond
		prov := newProvider(t, srv, opts)
		entered := srv.Hang()

		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		err := prov.Contains(context.Background(), lookups)

		require.ErrorIs(t, err, valkeysegment.ErrTimeout)
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
		assert.NotEmpty(t, entered, "the server got the command")
		assert.Equal(t, valkeysegment.Status{LastFailure: valkeysegment.ClassTimeout}, prov.Status())
	})

	cancelTests := []struct {
		name    string
		lookups int
	}{
		{name: "the cancel of the caller ends a hung call", lookups: 1},
		{name: "the cancel ends a batch above the blocking pipeline threshold of valkey-go", lookups: 2100},
	}

	for _, tt := range cancelTests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := baseOptions(nil)
			opts.Timeout = time.Hour // only the cancel can end the call
			prov := newProvider(t, srv, opts)
			entered := srv.Hang()
			ctx, cancel := context.WithCancel(context.Background())
			errs := make(chan error, 1)
			lookups := make([]segment.Lookup, tt.lookups)

			for i := range lookups {
				lookups[i] = lk(segFlags, "id"+strconv.Itoa(i))
			}

			go func() { errs <- prov.Contains(ctx, lookups) }()

			select {
			case <-entered:
			case err := <-errs:
				require.Fail(t, "the call ended before the server got the command", "%v", err)
			case <-time.After(callTimeout):
				require.Fail(t, "the server did not get the command")
			}

			cancel()

			select {
			case err := <-errs:
				require.ErrorIs(t, err, valkeysegment.ErrCanceled)
			case <-time.After(callTimeout):
				assert.Fail(t, "the call did not end after the cancel")
			}
		})
	}
}

func TestShutdownIsBounded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		name       string
		pipelining valkeysegment.Pipelining
	}{
		{
			name:       "always ends the call in flight as canceled",
			pipelining: valkeysegment.PipeliningAlways,
			wantErr:    valkeysegment.ErrCanceled,
		},
		{
			name:       "auto ends the call in flight when the client closes, also as canceled",
			pipelining: valkeysegment.PipeliningAuto,
			wantErr:    valkeysegment.ErrCanceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := baseOptions(nil)
			opts.Pipelining = tt.pipelining
			prov := newProvider(t, srv, opts)
			entered := srv.Hang()
			errs := make(chan error, 1)

			go func() { errs <- prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}) }()

			select {
			case <-entered:
			case err := <-errs:
				require.Fail(t, "the call ended before the server got the command", "%v", err)
			case <-time.After(callTimeout):
				require.Fail(t, "the server did not get the command")
			}

			ctx, cancel := context.WithCancel(context.Background())
			cancel() // Shutdown has no time to wait

			require.ErrorIs(t, prov.Shutdown(ctx), context.Canceled, "Shutdown gives up when its context ends")

			select {
			case err := <-errs:
				require.ErrorIs(t, err, tt.wantErr, "the call in flight was ended by Shutdown")
			case <-time.After(callTimeout):
				assert.Fail(t, "the call in flight was not ended by Shutdown")
			}

			// after a Shutdown that timed out the provider is closed for every later call
			lookups := []segment.Lookup{lk(segBeta, idAlice)}

			require.ErrorIs(t, prov.Contains(context.Background(), lookups), valkeysegment.ErrClosed)
			require.ErrorIs(t, prov.Init(context.Background()), valkeysegment.ErrClosed)
		})
	}
}

func TestExists(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	prov := newProvider(t, srv, baseOptions(nil))

	got, err := prov.Exists(context.Background(), []string{segBeta, segGhost, segFlags, segNope})
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.Unknown, segment.Unknown}, got)

	got, err = prov.Exists(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, got)

	got, err = prov.Exists(context.Background(), []string{segFlags})
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Unknown}, got)

	srv.FailSegment("ghost")

	got, err = prov.Exists(context.Background(), []string{segBeta, segGhost})

	var lerr *valkeysegment.LookupError

	require.ErrorAs(t, err, &lerr)
	assert.Equal(t, &valkeysegment.LookupError{Class: valkeysegment.ClassServer, Failed: 1, Total: 2}, lerr)
	assert.Equal(t, []segment.State{segment.Member, segment.Unknown}, got)

	srv.Heal()
	srv.Fail()

	got, err = prov.Exists(context.Background(), []string{segBeta})
	require.ErrorIs(t, err, valkeysegment.ErrUnavailable)
	assert.Equal(t, []segment.State{segment.Unknown}, got)

	srv.Heal()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = prov.Exists(ctx, []string{segBeta})
	require.ErrorIs(t, err, valkeysegment.ErrCanceled)

	srv.answer(replyOK)

	_, err = prov.Exists(context.Background(), []string{segBeta})
	require.ErrorIs(t, err, valkeysegment.ErrProtocol)
}

func setupInitTest(
	t *testing.T, optsFn func(*valkeysegment.Options), arrange func(*stubServer),
) (*valkeysegment.Provider, *stubServer) {
	t.Helper()

	srv := loaded(t)
	opts := baseOptions(nil)
	opts.Segments = map[string]valkeysegment.SegmentOptions{
		segBeta: {Key: keyBeta}, segFlags: {Layout: valkeysegment.LayoutKeys, Key: flagPrefix},
	}

	if optsFn != nil {
		optsFn(opts)
	}

	prov := newProvider(t, srv, opts)

	if arrange != nil {
		arrange(srv)
	}

	return prov, srv
}

func TestInit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		opts    func(*valkeysegment.Options)
		arrange func(*stubServer)
		name    string
		want    initWant
	}{
		{
			name: "a store that has the commands",
			want: initWant{smis: 1, exists: 2, readyFlag: true},
		},
		{
			name: "PING refused by the ACL: the other probes tell that the store answers",
			arrange: func(s *stubServer) {
				s.refuseWith("ping", "-NOPERM this user has no permissions to run the 'ping' command\r\n")
			},
			want: initWant{smis: 1, exists: 2, readyFlag: true},
		},
		{
			name: "a missing key is not checked when it is a non-member",
			opts: func(o *valkeysegment.Options) { o.MissingKey = valkeysegment.MissingNotMember },
			want: initWant{smis: 1, exists: 1, readyFlag: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, srv := setupInitTest(t, tt.opts, tt.arrange)
			require.NoError(t, prov.Init(context.Background()))
			assert.Equal(t, tt.want, initWant{
				smis:      srv.count("smismember"),
				exists:    srv.count("exists"),
				readyFlag: prov.Status().Ready,
			})
		})
	}
}

func TestInit_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		arrange     func(*stubServer)
		wantErr     error
		wantMessage string
		want        initWant
	}{
		{
			name:    "SMISMEMBER refused",
			arrange: func(s *stubServer) { s.refuse("smismember") },
			wantErr: valkeysegment.ErrServer,
			wantMessage: "valkey segment: init failed: the command SMISMEMBER is not available: " +
				"valkey segment: store returned an error",
			want: initWant{smis: 1, exists: 2},
		},
		{
			name: "SMISMEMBER answers WRONGTYPE: the key holds another type",
			arrange: func(s *stubServer) {
				s.refuseWith("smismember", "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
			},
			wantErr: valkeysegment.ErrServer,
			wantMessage: "valkey segment: init failed: the key holds a value of another type: " +
				"valkey segment: store returned an error",
			want: initWant{smis: 1, exists: 2},
		},
		{
			name:        "store down",
			arrange:     func(s *stubServer) { s.Fail() },
			wantErr:     valkeysegment.ErrUnavailable,
			wantMessage: "valkey segment: init failed: valkey segment: store unavailable",
		},
		{
			name:        "a probe answers an OK",
			arrange:     func(s *stubServer) { s.answer(replyOK) },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
			want:        initWant{smis: 1, exists: 2},
		},
		{
			name:        "a probe answers a bulk string",
			arrange:     func(s *stubServer) { s.answer("$3\r\nfoo\r\n") },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
			want:        initWant{smis: 1, exists: 2},
		},
		{
			name:        "a probe answers a list of the wrong length",
			arrange:     func(s *stubServer) { s.answer("*2\r\n:0\r\n:0\r\n") },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
			want:        initWant{smis: 1, exists: 2},
		},
		{
			name:        "a probe answers a nil",
			arrange:     func(s *stubServer) { s.answer("_\r\n") },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
			want:        initWant{smis: 1, exists: 2},
		},
		{
			name:        "EXISTS answers a count that is not 0 or 1",
			arrange:     func(s *stubServer) { s.answerOnly("exists", ":7\r\n") },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
			want:        initWant{smis: 1, exists: 2},
		},
		{
			name:        "EXISTS answers a bulk string",
			arrange:     func(s *stubServer) { s.answerOnly("exists", "$1\r\n1\r\n") },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
			want:        initWant{smis: 1, exists: 2},
		},
		{
			name:        "ping answers something else",
			arrange:     func(s *stubServer) { s.pongWith("+NOPE\r\n") },
			wantErr:     valkeysegment.ErrProtocol,
			wantMessage: msgInitProtocol,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, srv := setupInitTest(t, nil, tt.arrange)
			err := prov.Init(context.Background())
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorIs(t, err, valkeysegment.ErrInit)
			require.EqualError(t, err, tt.wantMessage)
			assert.Equal(t, tt.want, initWant{
				smis:      srv.count("smismember"),
				exists:    srv.count("exists"),
				readyFlag: prov.Status().Ready,
			})
		})
	}
}

func TestInitCapsTheProbes(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	segs := map[string]valkeysegment.SegmentOptions{}

	for i := range 2 * valkeysegment.MaxInitProbes {
		segs["s"+strconv.Itoa(i)] = valkeysegment.SegmentOptions{Key: "ns" + strconv.Itoa(i) + ":{x}"}
	}

	// two segments of one namespace are probed once
	segs["twin"] = valkeysegment.SegmentOptions{Key: "ns0:{y}"}

	prov := newProvider(
		t,
		srv,
		&valkeysegment.Options{
			Segments: segs, Timeout: callTimeout, MissingKey: valkeysegment.MissingNotMember, Atomic: new(false),
			Observer: nil,
			Logger:   nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)

	require.NoError(t, prov.Init(context.Background()))
	assert.Equal(t, valkeysegment.MaxInitProbes, srv.count("smismember"))
	assert.Equal(t, 1, srv.count("ping"))
}

func TestInitCanceled(t *testing.T) {
	t.Parallel()

	prov := newProvider(t, loaded(t), baseOptions(nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := prov.Init(ctx)
	require.ErrorIs(t, err, valkeysegment.ErrInit)
	require.ErrorIs(t, err, valkeysegment.ErrCanceled)
}

func TestNewAndDial(t *testing.T) {
	t.Parallel()

	_, err := valkeysegment.New(nil, nil)
	require.ErrorIs(t, err, valkeysegment.ErrNilClient)

	_, err = valkeysegment.Dial(nil, nil)
	require.ErrorIs(t, err, valkeysegment.ErrNilClient)

	srv := loaded(t)

	_, err = valkeysegment.Dial(
		srv.clientOption(),
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Timeout:    -1,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.ErrorIs(t, err, valkeysegment.ErrInvalidOptions)

	// the dial itself fails, with an error that names the address: no port is involved, so no parallel test can
	// answer on it
	const addr = "valkey.test.invalid:6379"

	opt := srv.clientOption()
	opt.InitAddress = []string{addr}
	opt.DialCtxFn = func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
		return nil, fmt.Errorf("%w: %s", errRefusedDial, addr)
	}

	_, err = valkeysegment.Dial(opt, nil)
	require.ErrorIs(t, err, valkeysegment.ErrInit)
	require.ErrorIs(t, err, valkeysegment.ErrUnavailable)
	assert.NotContains(t, err.Error(), addr, "an error never holds the address")
}

func TestOptionsValidation(t *testing.T) {
	t.Parallel()

	prov, validErr := valkeysegment.New(
		&fakeClient{},
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			Timeout:          0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.NoError(t, validErr)
	assert.NotNil(t, prov)

	tests := []struct {
		name    string
		opts    *valkeysegment.Options
		wantErr string
	}{
		{
			name: "negative timeout",
			opts: &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown,
				Timeout:    -1,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: "valkey segment: invalid options: timeout is negative",
		},
		{
			name: "negative max id",
			opts: &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown,
				MaxIDBytes: -1,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: "valkey segment: invalid options: max id bytes is negative",
		},
		{
			name: "bad missing key",
			opts: &valkeysegment.Options{
				MissingKey: "x",
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: `valkey segment: invalid options: missing key must be unknown or notMember, got "x"`,
		},
		{
			name: "bad missing key of a segment",
			opts: &valkeysegment.Options{Segments: map[string]valkeysegment.SegmentOptions{
				"a": {MissingKey: "x"},
			},
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: `valkey segment: invalid options: "a": missing key must be unknown or notMember, got "x"`,
		},
		{
			name: "bad segment name",
			opts: &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown,
				Segments:   map[string]valkeysegment.SegmentOptions{"a b": {}},
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: `valkey segment: invalid options: invalid segment name: "a b"`,
		},
		{
			name: "bad layout",
			opts: &valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown,
				Segments:   map[string]valkeysegment.SegmentOptions{"a": {Layout: "x"}},
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: `valkey segment: invalid options: "a": layout must be set or keys, got "x"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := valkeysegment.New(&fakeClient{}, tt.opts)
			require.ErrorIs(t, err, valkeysegment.ErrInvalidOptions)
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestDialDoesNotUseCachingOrRetryByDefault(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	opts := baseOptions(nil)
	opts.Timeout = time.Second
	prov := newProvider(t, srv, opts)

	require.NoError(t, prov.Init(context.Background()))
	assert.Zero(t, srv.count("client tracking"), "no client-side caching")

	before := srv.count("exists")

	srv.Fail()

	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	require.ErrorIs(t, prov.Contains(context.Background(), lookups), valkeysegment.ErrUnavailable)
	assert.Equal(
		t,
		1,
		srv.count("exists")-before,
		"a failed read is not sent again (the key check is the first command)",
	)
}

func TestDialValidatesTheClientSettingsAndNewIgnoresThem(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		wantErr string
		opts    valkeysegment.Options
	}{
		{
			name: "bad pipelining",
			opts: valkeysegment.Options{
				MissingKey: valkeysegment.MissingUnknown,
				Pipelining: "off",
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: `valkey segment: invalid options: pipelining must be always or auto, got "off"`,
		},
		{
			name: "negative blocking pipeline",
			opts: valkeysegment.Options{
				MissingKey:       valkeysegment.MissingUnknown,
				BlockingPipeline: -1,
				Segments:         nil,
				Observer:         nil,
				Atomic:           nil,
				Logger:           nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: "valkey segment: invalid options: blocking pipeline is negative",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := valkeysegment.Dial(loaded(t).clientOption(), &tt.opts)

			require.ErrorIs(t, err, valkeysegment.ErrInvalidOptions)
			require.EqualError(t, err, tt.wantErr)

			prov, newErr := valkeysegment.New(&fakeClient{}, &tt.opts)

			require.NoError(t, newErr, "a client that you pass is not configured by these fields")
			assert.NotNil(t, prov)
		})
	}
}

func TestContainsTrustsNothingOfABatchWithAWrongShape(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		replies    []string
		lookups    []segment.Lookup
		wantStates []segment.State
		wantFailed int
	}{
		{
			name:       "EXISTS 1 then 7 keeps neither",
			replies:    []string{replyOne, ":7\r\n"},
			lookups:    []segment.Lookup{lk(segFlags, idAlice), lk(segFlags, "zed")},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantFailed: 2,
		},
		{
			name:       "EXISTS as a bulk string is not an integer",
			replies:    []string{"$1\r\n1\r\n"},
			lookups:    []segment.Lookup{lk(segFlags, idAlice)},
			wantStates: []segment.State{segment.Unknown},
			wantFailed: 1,
		},
		{
			name:       "a null element of SMISMEMBER is not a 0",
			replies:    []string{replyOne, "*1\r\n_\r\n"},
			lookups:    []segment.Lookup{lk(segBeta, "zed")},
			wantStates: []segment.State{segment.Unknown},
			wantFailed: 1,
		},
		{
			name:       "a bulk string element of SMISMEMBER is not an integer",
			replies:    []string{replyOne, "*1\r\n$1\r\n1\r\n"},
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Unknown},
			wantFailed: 1,
		},
		{
			name:       "a good SMISMEMBER next to a bad EXISTS keeps neither",
			replies:    []string{replyOne, replyOneIn, ":7\r\n"},
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice)},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantFailed: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			prov := newProvider(t, srv, baseOptions(nil))

			require.NoError(t, prov.Init(context.Background()))
			srv.answerSequence(tt.replies...)

			err := prov.Contains(context.Background(), tt.lookups)

			assert.Equal(t, &valkeysegment.LookupError{
				Class: valkeysegment.ClassProtocol, Failed: tt.wantFailed, Total: len(tt.lookups),
			}, err)
			assert.Equal(t, tt.wantStates, states(tt.lookups))
		})
	}
}

func TestAKeyThatAppearsBetweenTheCheckAndTheLookupIsNeverANonMember(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		replies    []string
		wantStates []segment.State
	}{
		{
			name:       "created after the key check, the member is a member",
			replies:    []string{":0\r\n", replyOneIn},
			wantStates: []segment.State{segment.Member},
		},
		{
			name:       "created after the key check, a non-member stays unknown",
			replies:    []string{":0\r\n", "*1\r\n:0\r\n"},
			wantStates: []segment.State{segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			prov := newProvider(t, srv, baseOptions(nil))

			require.NoError(t, prov.Init(context.Background()))
			srv.answerSequence(tt.replies...)

			lookups := []segment.Lookup{lk(segBeta, "zed")}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, tt.wantStates, states(lookups))
		})
	}
}

func TestExistsTrustsNothingOfABatchWithAWrongShape(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	prov := newProvider(t, srv, baseOptions(nil))

	require.NoError(t, prov.Init(context.Background()))
	srv.answerSequence(replyOne, ":7\r\n")

	got, err := prov.Exists(context.Background(), []string{segBeta, segGhost})

	assert.Equal(t, &valkeysegment.LookupError{Class: valkeysegment.ClassProtocol, Failed: 2, Total: 2}, err)
	assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, got)
}

func TestClientOption(t *testing.T) {
	t.Parallel()

	// a command is built by the builder of a client, which only needs to connect
	client, err := valkey.NewClient(*newStubServer(t).clientOption())
	require.NoError(t, err)
	t.Cleanup(client.Close)

	builder := client.B()

	sscan := builder.Sscan().Key("k").Cursor(0).Build()
	get := builder.Get().Key("k").Build()
	smismember := builder.Smismember().Key("k").Member("a").Build()
	exists := builder.Exists().Key("k").Build()
	scard := builder.Scard().Key("k").Build()
	toReplicas := func(valkey.Completed) bool { return true }

	tests := []struct {
		name                 string
		wantUser             string
		replicaCommands      []valkey.Completed
		wantRouted           []bool
		wantAddress          []string
		opts                 valkeysegment.Options
		base                 valkey.ClientOption
		wantBlockingPipeline int
		wantAlways           bool
		wantDisableRetry     bool
		wantReplicaChoice    bool
	}{
		{
			name: "defaults are safe", wantAlways: true, wantDisableRetry: true, wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "always",
			opts: valkeysegment.Options{
				Pipelining: valkeysegment.PipeliningAlways,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantAlways:           true,
			wantDisableRetry:     true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "auto is the library default",
			opts: valkeysegment.Options{
				Pipelining: valkeysegment.PipeliningAuto,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				Logger:     nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantDisableRetry:     true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "retry",
			opts: valkeysegment.Options{
				Retry:    true,
				Segments: nil,
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
			},
			wantAlways:           true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "blocking pipeline threshold",
			opts: valkeysegment.Options{
				BlockingPipeline: 500,
				Segments:         nil,
				Observer:         nil,
				Atomic:           nil,
				Logger:           nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantAlways:           true,
			wantDisableRetry:     true,
			wantBlockingPipeline: 500,
		},
		{
			name: "the settings of the client are overridden and the rest is kept",
			base: valkey.ClientOption{
				InitAddress: []string{"a:1"}, Username: "u", DisableAutoPipelining: true, BlockingPipeline: 7,
			},
			wantAddress: []string{"a:1"}, wantUser: "u", wantAlways: true, wantDisableRetry: true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "no replica choice stays none", wantAlways: true, wantDisableRetry: true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "a snapshot read never goes to a replica, the other commands keep the choice of the caller",
			base: valkey.ClientOption{SendToReplicas: toReplicas}, wantAlways: true, wantDisableRetry: true,
			wantBlockingPipeline: math.MaxInt, wantReplicaChoice: true,
			replicaCommands: []valkey.Completed{sscan, get, scard, smismember, exists},
			wantRouted:      []bool{false, false, false, true, true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := tt.base

			got := valkeysegment.ClientOption(&tt.base, &tt.opts)

			assert.Equal(t, tt.wantAlways, got.AlwaysPipelining)
			assert.False(t, got.DisableAutoPipelining)
			assert.True(t, got.DisableCache, "lookups are never cached by the client")
			assert.Equal(t, tt.wantDisableRetry, got.DisableRetry)
			assert.Equal(t, tt.wantBlockingPipeline, got.BlockingPipeline)
			assert.Equal(t, tt.wantAddress, got.InitAddress)
			assert.Equal(t, tt.wantUser, got.Username)
			assert.Equal(t, before.BlockingPipeline, tt.base.BlockingPipeline, "the base is not changed")
			assert.Equal(t, tt.wantReplicaChoice, got.SendToReplicas != nil)

			if tt.wantReplicaChoice {
				routed := make([]bool, 0, len(tt.replicaCommands))
				for _, cmd := range tt.replicaCommands {
					routed = append(routed, got.SendToReplicas(cmd))
				}

				require.Equal(t, tt.wantRouted, routed)
			}
		})
	}
}

func (r stubRacer) LoadDuringLookup(seg string, members []string) {
	key := "seg:{" + seg + "}"

	r.srv.removeSet(key)

	var once sync.Once

	r.srv.OnCommand(func(string) {
		once.Do(func() { r.srv.setMembers(key, members...) })
	})
}

func TestProviderConformsOnTheStubServer(t *testing.T) {
	t.Parallel()

	layouts := []struct {
		name   string
		layout valkeysegment.Layout
	}{
		{name: "set layout", layout: valkeysegment.LayoutSet},
		{name: nameKeysLayout, layout: valkeysegment.LayoutKeys},
	}

	modes := []valkeysegment.Pipelining{
		valkeysegment.PipeliningAlways,
		valkeysegment.PipeliningAuto,
	}

	for _, tt := range layouts {
		for _, mode := range modes {
			t.Run(tt.name+"/"+string(mode), func(t *testing.T) {
				t.Parallel()

				segmenttest.Run(t, func(data segmenttest.Data) (segmenttest.Fixture, error) {
					return stubFixture(t, tt.layout, mode, data)
				}, nil)
			})
		}
	}
}

// stubFixture serves the data from a stub server in the layout, and dials it with the pipelining mode.
func stubFixture(
	t *testing.T, layout valkeysegment.Layout, mode valkeysegment.Pipelining, data segmenttest.Data,
) (segmenttest.Fixture, error) {
	t.Helper()

	srv := newStubServer(t)
	segs := map[string]valkeysegment.SegmentOptions{}

	for name, ids := range data {
		if layout == valkeysegment.LayoutSet {
			segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}"}
			srv.setMembers("seg:{"+name+"}", ids...)

			continue
		}

		segs[name] = valkeysegment.SegmentOptions{
			Layout: valkeysegment.LayoutKeys,
			Key:    "seg:" + name + ":",
		}

		for _, id := range ids {
			srv.setKey("seg:" + name + ":" + id)
		}
	}

	prov, err := valkeysegment.Dial(
		srv.clientOption(),
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown,
			Segments:   segs,
			Pipelining: mode,
			Timeout:    conformTimeout,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	if err != nil {
		return segmenttest.Fixture{}, fmt.Errorf("dial: %w", err)
	}

	closeFixture := func() {
		srv.Release() // a held command must end before Shutdown waits for it

		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		assert.NoError(t, prov.Shutdown(ctx))
	}

	fixture := segmenttest.Fixture{
		Provider: prov,
		Missing:  segment.MissingUnknown,
		Backend:  srv,
		Close:    closeFixture,
	}

	if layout == valkeysegment.LayoutSet {
		fixture.Racer = stubRacer{srv: srv}
	}

	return fixture, nil
}

func TestProviderAtomicExistence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic     *bool
		name       string
		missing    valkeysegment.MissingKey
		wantAtomic bool
	}{
		{name: "unknown, default", missing: valkeysegment.MissingUnknown, wantAtomic: true},
		{name: "unknown, atomic true", missing: valkeysegment.MissingUnknown, atomic: new(true), wantAtomic: true},
		{name: "unknown, atomic false", missing: valkeysegment.MissingUnknown, atomic: new(false)},
		{name: "notMember, default has no existence check", missing: valkeysegment.MissingNotMember},
		{name: "missingKey unset is notMember", missing: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := atomicOptions(nil)
			opts.MissingKey = tt.missing
			opts.Atomic = tt.atomic

			prov := newProvider(t, loaded(t), opts)

			assert.Equal(t, tt.wantAtomic, prov.AtomicExistence())
			assert.Equal(t, tt.wantAtomic, segment.HasAtomicExistence(prov))
		})
	}
}

// TestAtomicExistenceWhenASetIsCreated creates the set when the first command of the lookup has been served or
// queued: the atomic check sees the set whole, the plain pair reads EXISTS first and gives an unknown or a member.
func TestAtomicExistenceWhenASetIsCreated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic     *bool
		name       string
		wantStates []segment.State
	}{
		{name: "atomic", wantStates: []segment.State{segment.Member, segment.NotMember}},
		{
			name: "off: the existence check ran first, so a non-member of the new set is unknown", atomic: new(false),
			wantStates: []segment.State{segment.Member, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)

			var once sync.Once

			srv.OnCommand(func(string) {
				once.Do(func() { srv.setMembers(keyBeta, idAlice) })
			})

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic

			prov := newProvider(t, srv, opts)
			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, tt.wantStates, states(lookups))
		})
	}
}

// The provider states the behaviour of its store: it starts, stops, reports on and checks the existence of it.
func TestProvider_CapabilitiesStateTheLifecycle(t *testing.T) {
	t.Parallel()

	prov := newProvider(t, loaded(t), atomicOptions(nil))

	caps := prov.Capabilities()

	assert.Same(t, prov, caps.Initializer)
	assert.Same(t, prov, caps.Shutdowner)
	assert.Same(t, prov, caps.Existencer)
	assert.Same(t, prov, caps.Health)
	assert.Same(t, prov, caps.Atomic)
	assert.Nil(t, caps.Stale)
	assert.False(t, caps.AnswersFromMemory)
}
