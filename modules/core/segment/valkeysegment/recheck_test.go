package valkeysegment_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	replyNoPermHMGet = "-NOPERM this user has no permissions to run the 'hmget' command\r\n"
	replyNoPermMulti = "-NOPERM this user has no permissions to run the 'multi' command\r\n"
	replyLoading     = "-LOADING Valkey is loading the dataset in memory\r\n"
	lineWarnHMGet    = "+hmget"
	lineBackHMGet    = "may run HMGET again"
	lineWarnMulti    = "+multi +exec"
	lineBackMulti    = "may run MULTI and EXEC again"
	allow            = "allow"
	sec              = time.Second
	awaitBound       = 10 * time.Second
)

// stepClock is a clock that a test moves by hand.
type stepClock struct {
	now time.Time
	mu  sync.Mutex
}

// retryStep is one call at a moment: what the server answers from now on (reply: allow lets the command through, ""
// leaves the answer as it was), the commands that reached the server in all since Init, and the state afterwards.
type retryStep struct {
	reply         string
	at            time.Duration
	wantCommands  int
	wantRefused   bool
	wantRecovered int
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *stepClock) at(since time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = clocktest.Instant().Add(since)
}

// metaSchedule: Init finds the denial at time 0, the first try is due after one minute and the wait doubles to the cap
// of 15 minutes (3 tries refused, one that is answered LOADING, then the wait of 15 minutes twice), and the user is
// granted the permission before the try at 3600 s.
func metaSchedule() []retryStep {
	return []retryStep{
		{at: 59 * sec, wantCommands: 1, wantRefused: true},
		{at: 60 * sec, wantCommands: 2, wantRefused: true},
		{at: 179 * sec, wantCommands: 2, wantRefused: true},
		{at: 180 * sec, wantCommands: 3, wantRefused: true},
		{at: 419 * sec, wantCommands: 3, wantRefused: true},
		{at: 420 * sec, reply: replyLoading, wantCommands: 4, wantRefused: true},
		{at: 899 * sec, wantCommands: 4, wantRefused: true},
		{at: 900 * sec, reply: replyNoPermHMGet, wantCommands: 5, wantRefused: true},
		{at: 1799 * sec, wantCommands: 5, wantRefused: true},
		{at: 1800 * sec, wantCommands: 6, wantRefused: true},
		{at: 2699 * sec, wantCommands: 6, wantRefused: true},
		{at: 2700 * sec, wantCommands: 7, wantRefused: true},
		{at: 3599 * sec, reply: allow, wantCommands: 7, wantRefused: true},
		{at: 3600 * sec, wantCommands: 8, wantRecovered: 1},
		{at: 3601 * sec, wantCommands: 9, wantRecovered: 1},
	}
}

func arrangeReply(srv *stubServer, command, denied, reply string) {
	switch reply {
	case "":
	case allow:
		srv.refuse("")
	default:
		srv.refuseWith(command, reply)
	}

	_ = denied
}

func TestProvider_MetadataRecoversFromANoPerm(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	srv.refuseWith(nameHMGet, replyNoPermHMGet)
	writeMeta(srv, snapAlpha, 3)

	clk := &stepClock{}
	clk.at(0)

	prov := metaProviderOn(t, srv, clk.Now, snapAlpha)
	ctx, logs := loggedContext(t)

	require.NoError(t, prov.Init(ctx))
	require.True(t, prov.Status().MetadataDenied, "Init found the denial")

	for _, step := range metaSchedule() {
		clk.at(step.at)
		arrangeReply(srv, nameHMGet, replyNoPermHMGet, step.reply)

		require.NoError(t, prov.RefreshMeta(ctx), "at %s", step.at)

		assert.Equal(t, step.wantCommands, srv.count("hmget"), "HMGETs at %s", step.at)
		assert.Equal(t, step.wantRefused, prov.Status().MetadataDenied, "state at %s", step.at)
		assert.Equal(t, step.wantRecovered, strings.Count(logs.String(), lineBackHMGet), "INFO at %s", step.at)
		assert.Equal(t, 1, strings.Count(logs.String(), lineWarnHMGet), "one WARN, never more, at %s", step.at)
	}

	version, err := prov.Version(ctx, snapAlpha)
	require.NoError(t, err, "the metadata is followed again")
	assert.NotEmpty(t, version)

	_, found := prov.MetaOf(snapAlpha)
	assert.True(t, found)
}

// awaitTries waits until the background tries of the transaction number n: the try of a call runs beside it, and a
// counter that only grows is the signal that one ended (no sleep, no guess).
func awaitTries(t *testing.T, prov *valkeysegment.Provider, n uint64) {
	t.Helper()

	require.Eventually(t, func() bool { return prov.Status().TransactionTries >= n }, awaitBound, time.Millisecond,
		"the try number %d", n)
}

// TestProvider_TransactionRecoversFromANoPerm: the tries run in the background on the schedule 1, 2, 4 minutes; the
// call that claims a try answers at once (MULTI is refused, so no call sends one itself), and the call after a try that
// found MULTI allowed runs in a transaction.
func TestProvider_TransactionRecoversFromANoPerm(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	srv.refuseWith(cmdMULTI, replyNoPermMulti)

	clk := &stepClock{}
	clk.at(0)

	opts := atomicOptions(nil)
	opts.Now = clk.Now

	prov := newProvider(t, srv, opts)
	ctx, logs := loggedContext(t)

	require.NoError(t, prov.Init(ctx))
	require.False(t, prov.Status().Transaction, "Init found the denial")

	base := srv.count("multi")
	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	steps := []struct {
		reply string
		at    time.Duration
		// wantTries are the tries that ended after the call, wantMultis the MULTIs of all of them (a refused try is
		// one MULTI and the calls send none while the transaction is off)
		wantTries, wantMultis uint64
		wantRecovered         int
		// skipMultis leaves the MULTIs out of the check: the call that claims the recovering try may run before or
		// after the try ends, and send a MULTI of its own or not
		skipMultis bool
	}{
		{at: 59 * sec},
		{at: 60 * sec, wantTries: 1, wantMultis: 1},
		{at: 179 * sec, wantTries: 1, wantMultis: 1},
		{at: 180 * sec, wantTries: 2, wantMultis: 2},
		{at: 419 * sec, reply: allow, wantTries: 2, wantMultis: 2},
		{at: 420 * sec, wantTries: 3, wantRecovered: 1, skipMultis: true},
	}

	for _, step := range steps {
		clk.at(step.at)
		arrangeReply(srv, cmdMULTI, replyNoPermMulti, step.reply)

		require.NoError(t, prov.Contains(ctx, lookups), "at %s", step.at)
		assert.Equal(t, []segment.State{segment.Member}, states(lookups), "the answer at %s", step.at)

		awaitTries(t, prov, step.wantTries)

		assert.Equal(t, step.wantTries, prov.Status().TransactionTries, "tries at %s", step.at)

		if !step.skipMultis {
			assert.Equal(t, step.wantMultis, uint64(srv.count("multi")-base), "MULTIs at %s", step.at)
		}

		assert.Equal(t, step.wantRecovered == 1, prov.Status().Transaction, "state at %s", step.at)
		assert.Equal(t, step.wantRecovered, strings.Count(logs.String(), lineBackMulti), "INFO at %s", step.at)
		assert.Equal(t, 1, strings.Count(logs.String(), lineWarnMulti), "one WARN, never more, at %s", step.at)
	}

	// the call after the recovery runs in a transaction again: one MULTI of its own
	before := srv.count("multi")

	require.NoError(t, prov.Contains(ctx, lookups))
	assert.Equal(t, before+1, srv.count("multi"), "one MULTI for the call")
}

// TestProvider_TransactionRecheckAnswers: a try whose command ran but answered WRONGTYPE (the key of the probe holds
// another kind of value) found MULTI and EXEC allowed: the transaction is back. A try whose client panicked ends with
// no answer and gives the claim back, so the next try runs.
func TestProvider_TransactionRecheckAnswers(t *testing.T) {
	t.Parallel()

	t.Run("wrongtype is an answer", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		srv.refuseWith(cmdMULTI, replyNoPermMulti)

		clk := &stepClock{}
		clk.at(0)

		opts := atomicOptions(nil)
		opts.Now = clk.Now

		prov := newProvider(t, srv, opts)
		ctx, _ := loggedContext(t)

		require.NoError(t, prov.Init(ctx))

		srv.refuse("")
		srv.FailSegment(segBeta)
		srv.FailSegment(keyBeta)

		clk.at(60 * sec)
		require.NoError(t, prov.Contains(ctx, []segment.Lookup{lk(segFlags, idAlice)}))
		awaitTries(t, prov, 1)
		assert.True(t, prov.Status().Transaction, "the permission is back")
	})

	t.Run("a panic gives the claim back", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		srv.refuseWith(cmdMULTI, replyNoPermMulti)

		clk := &stepClock{}
		clk.at(0)

		client := faulty(t, srv, nil)
		opts := atomicOptions(nil)
		opts.Now = clk.Now

		prov, err := valkeysegment.New(client, opts)
		require.NoError(t, err)

		ctx, _ := loggedContext(t)

		require.NoError(t, prov.Init(ctx))

		client.panics = true

		clk.at(60 * sec)

		testhelpers.LogError(t, prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}))
		awaitTries(t, prov, 1)

		client.panics = false

		clk.at(61 * sec)
		require.NoError(t, prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}))
		awaitTries(t, prov, 2)
		assert.Equal(t, uint64(2), prov.Status().TransactionTries, "the next try ran: the claim was given back")
	})
}

// TestProvider_TransactionRecheckIsOffTheEvaluationPath: with the transaction denied and the recheck due, 8 evaluations
// at once make one round trip each (the counter of the provider), the recheck is one try from the background, and the
// try is no round trip of an evaluation.
func TestProvider_TransactionRecheckIsOffTheEvaluationPath(t *testing.T) {
	t.Parallel()

	const callers = 8

	srv := loaded(t)
	srv.refuseWith(cmdMULTI, replyNoPermMulti)

	clk := &stepClock{}
	clk.at(0)

	counters := &valkeysegment.Counters{}
	opts := atomicOptions(counters)
	opts.Now = clk.Now

	prov := newProvider(t, srv, opts)
	ctx, _ := loggedContext(t)

	require.NoError(t, prov.Init(ctx))

	before := counters.Snapshot().RoundTrips

	clk.at(60 * sec) // the first try is due

	var wg sync.WaitGroup

	errs := make([]error, callers)

	for i := range callers {
		wg.Go(func() {
			errs[i] = prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
		})
	}

	wg.Wait()

	assert.Equal(t, make([]error, callers), errs)

	awaitTries(t, prov, 1)

	assert.Equal(t, uint64(1), prov.Status().TransactionTries, "one try, whatever the number of callers")
	assert.Equal(t, uint64(callers), counters.Snapshot().RoundTrips-before, "one round trip for each evaluation")
	assert.Equal(t, 1, srv.count("multi")-1, "the one MULTI is the try (Init sent the other)")
}

// TestProvider_RecheckIgnoresACallerThatLeft: a call whose context has ended at the instant a recheck is due makes no
// try and moves nothing: the next call finds the schedule where it was and tries (the transaction after the first
// minute, the metadata after its first minute).
func TestProvider_RecheckIgnoresACallerThatLeft(t *testing.T) {
	t.Parallel()

	t.Run("transaction", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		srv.refuseWith(cmdMULTI, replyNoPermMulti)

		clk := &stepClock{}
		clk.at(0)

		opts := atomicOptions(nil)
		opts.Now = clk.Now

		prov := newProvider(t, srv, opts)
		ctx, _ := loggedContext(t)

		require.NoError(t, prov.Init(ctx))

		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		gone, leave := context.WithCancel(ctx)
		leave()

		clk.at(60 * sec)
		require.Error(t, prov.Contains(gone, lookups))
		assert.Zero(t, prov.Status().TransactionTries, "no try for a call that left")

		srv.refuse("")

		clk.at(61 * sec)
		require.NoError(t, prov.Contains(ctx, lookups))
		awaitTries(t, prov, 1)
		assert.True(t, prov.Status().Transaction, "the schedule was not pushed out: the next call tried at 61 s")
	})

	t.Run("metadata", func(t *testing.T) {
		t.Parallel()

		srv := newStubServer(t)
		srv.refuseWith(nameHMGet, replyNoPermHMGet)
		writeMeta(srv, snapAlpha, 3)

		clk := &stepClock{}
		clk.at(0)

		prov := metaProviderOn(t, srv, clk.Now, snapAlpha)
		ctx, _ := loggedContext(t)

		require.NoError(t, prov.Init(ctx))
		require.True(t, prov.Status().MetadataDenied)

		gone, leave := context.WithCancel(ctx)
		leave()

		clk.at(60 * sec)

		require.NoError(t, prov.RefreshMeta(gone))

		srv.refuse("")

		clk.at(61 * sec)
		require.NoError(t, prov.RefreshMeta(ctx))
		assert.False(t, prov.Status().MetadataDenied, "the schedule was not pushed out: the next call tried at 61 s")
	})
}

// TestProvider_TransactionRecheckEndsWithShutdown: a try that is held by the store when Shutdown runs out of time ends
// with the provider: it is a try that ended (the counter) and no try that found the transaction back.
func TestProvider_TransactionRecheckEndsWithShutdown(t *testing.T) {
	t.Parallel()

	const heldCommands = 1 // the store holds the first command of the connection; the try waits behind it or is held

	srv := loaded(t)
	srv.refuseWith(cmdMULTI, replyNoPermMulti)

	clk := &stepClock{}
	clk.at(0)

	opts := atomicOptions(nil)
	opts.Now = clk.Now
	opts.Timeout = time.Hour // only Shutdown can end the held commands

	prov := newProvider(t, srv, opts)
	ctx, _ := loggedContext(t)

	require.NoError(t, prov.Init(ctx))

	entered := srv.Hang()

	clk.at(60 * sec)

	done := make(chan error, 1)

	go func() {
		done <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
	}()

	require.Eventually(t, func() bool { return len(entered) >= heldCommands }, awaitBound, time.Millisecond,
		"the store holds a command of the call")

	stop, cancel := context.WithTimeout(ctx, time.Millisecond)
	defer cancel()

	require.Error(t, prov.Shutdown(stop), "the held commands do not end in time")
	require.Error(t, <-done, "the call ends with Shutdown")
	awaitTries(t, prov, 1)
	assert.False(t, prov.Status().Transaction, "no recovery")
}

// TestProvider_MetadataRecheckAfterShutdown: a provider that was shut down makes no try, and the refresh answers.
func TestProvider_MetadataRecheckAfterShutdown(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	srv.refuseWith(nameHMGet, replyNoPermHMGet)
	writeMeta(srv, snapAlpha, 3)

	clk := &stepClock{}
	clk.at(0)

	prov := metaProviderOn(t, srv, clk.Now, snapAlpha)
	ctx, _ := loggedContext(t)

	require.NoError(t, prov.Init(ctx))
	require.NoError(t, prov.Shutdown(ctx))

	before := srv.count("hmget")

	clk.at(60 * sec)

	require.NoError(t, prov.RefreshMeta(ctx))
	assert.Equal(t, before, srv.count("hmget"), "no try after Shutdown")
}

func metaProviderOn(
	tb testing.TB, srv *stubServer, now func() time.Time, names ...string,
) *valkeysegment.Provider {
	tb.Helper()

	segs := map[string]valkeysegment.SegmentOptions{}
	for _, name := range names {
		segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}", MetaVersion: true, Snapshot: true}
	}

	return newProvider(tb, srv, &valkeysegment.Options{
		Segments: segs, KeyPrefix: metaPrefix, Timeout: callTimeout, Now: now,
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Reconnects:       nil,
		MissingKey:       "",
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
}

// TestProvider_TransactionRecheckSpanIsABackgroundRoot: the try of the transaction that a request claims runs as the
// root span of a background pass: a trace of its own, no parent, the attributes that tell it from a request, and the
// span of the request is left with no child of the try.
func TestProvider_TransactionRecheckSpanIsABackgroundRoot(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	srv.refuseWith(cmdMULTI, replyNoPermMulti)

	clk := &stepClock{}
	clk.at(0)

	sink := tracetest.NewSpanRecorder()
	tracer := trace.NewTracerProvider(trace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, tracer.Shutdown(context.WithoutCancel(t.Context()))) })

	opts := atomicOptions(nil)
	opts.Now = clk.Now
	opts.Tracing = tracing.New(tracer, nil, nil)

	prov := newProvider(t, srv, opts)
	ctx, _ := loggedContext(t)

	require.NoError(t, prov.Init(ctx))

	reqCtx, request := tracer.Tracer("test").Start(ctx, "request")

	clk.at(60 * sec) // the first try is due

	require.NoError(t, prov.Contains(reqCtx, []segment.Lookup{lk(segBeta, idAlice)}))
	request.End()

	// Shutdown waits for the try, which ends its span before it is counted as done
	stop, cancel := context.WithTimeout(ctx, awaitBound)
	defer cancel()

	require.NoError(t, prov.Shutdown(stop))
	require.Equal(t, uint64(1), prov.Status().TransactionTries)

	var spans []trace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == "segments transaction recheck" {
			spans = append(spans, span)
		}
	}

	require.Len(t, spans, 1, "one span for the one try")

	got := spans[0]

	assert.False(t, got.Parent().IsValid(), "a root span: no parent")
	assert.NotEqual(t, request.SpanContext().TraceID(), got.SpanContext().TraceID(), "a trace of its own")
	assert.ElementsMatch(t, []attribute.KeyValue{
		attribute.String(tracing.AttrWork, tracing.WorkBackground),
		attribute.String(tracing.AttrComponent, tracing.ComponentSegments),
	}, got.Attributes())
}

// TestProvider_TransactionRecheckNotStartedAfterShutdown: a call that was admitted before Shutdown began and reaches
// the claim of the try after it started starts no try: no MULTI reaches the store and the try is not counted.
func TestProvider_TransactionRecheckNotStartedAfterShutdown(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	srv.refuseWith(cmdMULTI, replyNoPermMulti)

	clk := &stepClock{}
	clk.at(0)

	// the clock holds the first read after it is armed: the call is inside the claim of the try, past its admission
	var (
		armed   atomic.Bool
		once    sync.Once
		entered = make(chan struct{})
		gate    = make(chan struct{})
	)

	opts := atomicOptions(nil)
	opts.Now = func() time.Time {
		if armed.Load() {
			once.Do(func() {
				close(entered)
				<-gate
			})
		}

		return clk.Now()
	}

	prov := newProvider(t, srv, opts)
	ctx, _ := loggedContext(t)

	require.NoError(t, prov.Init(ctx))

	multis := srv.count("multi")

	clk.at(60 * sec) // the first try is due
	armed.Store(true)

	call := make(chan error, 1)

	go func() { call <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	<-entered

	stop, cancel := context.WithCancel(ctx)
	defer cancel()

	down := make(chan error, 1)

	go func() { down <- prov.Shutdown(stop) }()

	// Shutdown marks the provider closed before it waits: the held call was admitted earlier
	require.Eventually(t, func() bool { return prov.Status().Closed }, awaitBound, time.Millisecond,
		"the provider is closed")

	close(gate)

	require.NoError(t, <-call, "the held call is answered")
	require.NoError(t, <-down, "the held call ended, so Shutdown had nothing to wait for")

	assert.Zero(t, prov.Status().TransactionTries, "no try was started")
	assert.Equal(t, multis, srv.count("multi"), "no MULTI of a try reached the store")
}
