package polling_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// waitScheduler is the scheduler of the tests: each wait reports its length and blocks until the test lets it go, until
// the source is nudged, or until the context ends.
type waitScheduler struct {
	waits   chan time.Duration
	release chan struct{}
}

// running starts Run on a source and returns what the test needs to drive and stop it.
type running struct {
	out    chan flagsource.Event
	done   chan error
	cancel context.CancelFunc
}

// gateLister holds the first listing after it returned its page, until the test opens the gate: the pass that made it
// is then past its listing and cannot see what is written afterwards.
type gateLister struct {
	*memStore

	listed chan struct{}
	open   chan struct{}
	once   sync.Once
}

// tracedStore is a store whose requests are client spans of the context they get: what an instrumented client does.
type tracedStore struct {
	*memStore

	tracer trace.Tracer
	// onList (optional) runs when a listing starts: a test cancels the pass from it.
	onList func()
}

func TestSource_Poll_Events(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	// the first pass: the flag set file with the bytes of the flag file it names, then the end of the pass
	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

	set := events[0]
	assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setsPrefix + "a.yaml"}, set.Set)
	assert.Equal(t, setA, string(set.Bytes))
	assert.NotEmpty(t, set.Marker)
	require.Len(t, set.Files, 1)
	assert.Equal(t, flagsource.File{
		Ref: flagsource.Ref{Connection: connSrc, Key: fileA}, Kind: flagsource.FileFlags,
		Marker: set.Files[0].Marker, Bytes: []byte(flagFile(1)),
	}, set.Files[0])
	assert.Equal(t, []flagsource.Ref{set.Set}, events[1].Present)

	// nothing changed: only the end of the pass, and one list and no read of an unchanged flag set file
	lists, gets, heads := store.lists.Load(), store.gets.Load(), store.heads.Load()
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Equal(t, lists+1, store.lists.Load(), "one list per source per pass")
	assert.Equal(t, heads+1, store.heads.Load(), "one request for the one flag file outside the source")
	assert.Equal(t, gets, store.gets.Load(), "no object is read: the listings say that nothing changed")
	assert.Zero(t, store.notModified.Load())

	// a changed flag file: the flag set file that names it is sent again, with the new bytes
	store.put(fileA, flagFile(10))

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagFile(10), string(events[0].Files[0].Bytes))

	// a vanished flag set file: gone, and no longer present
	store.remove(setsPrefix + "a.yaml")

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindGone, flagsource.KindPass}, kinds(events))
	assert.Equal(t, set.Set, events[0].Set)
	assert.Empty(t, events[1].Present)
}

func TestSource_Poll_Unreadable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		files      map[string]string
		wantReason flagsource.Reason
		wantDetail string
	}{
		{
			name:       "a flag file that is not there",
			files:      map[string]string{setsPrefix + "a.yaml": setA},
			wantReason: flagsource.ReasonNotFound, wantDetail: "flags src/flags/a.yaml: the object does not exist",
		},
		{
			name: "a connection that the bootstrap file does not have",
			files: map[string]string{
				setsPrefix + "a.yaml": "flags:\n  - {connection: elsewhere, key: x.yaml}\n",
			},
			wantReason: flagsource.ReasonUnresolved, wantDetail: "elsewhere",
		},
		{
			name:       "a key with a parent element",
			files:      map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: ../x.yaml}\n"},
			wantReason: flagsource.ReasonUnresolved, wantDetail: ". or .. element",
		},
		{
			name:       "an entry with a key and a prefix",
			files:      map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: a.yaml, prefix: b/}\n"},
			wantReason: flagsource.ReasonUnresolved, wantDetail: "exactly one of key and prefix",
		},
		{
			name:       "an extension that is not read",
			files:      map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: a.txt}\n"},
			wantReason: flagsource.ReasonUnresolved, wantDetail: "the extension",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newSource(t, newMemStore(tt.files), nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
			assert.Equal(t, tt.wantReason, events[0].Reason)
			assert.Contains(t, events[0].Detail, tt.wantDetail)
		})
	}
}

// A flag set file that cannot be decoded is sent as it is: the consumer finds the problem, the source has nothing to
// resolve.
func TestSource_Poll_UndecodableSetFile(t *testing.T) {
	t.Parallel()

	src := newSource(t, newMemStore(map[string]string{setsPrefix + "a.yaml": "flags: [oops\n"}), nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Empty(t, events[0].Files)
	assert.Equal(t, "flags: [oops\n", string(events[0].Bytes))
}

func TestSource_Poll_FailedPass(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)

	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	events, err := pass(t, src)
	require.Error(t, err)
	assert.Empty(t, events, "a failed pass sends nothing")
	assert.Equal(t, uint64(1), src.Stats().Failures)
	assert.NotEmpty(t, src.Stats().LastError)
	assert.Equal(t, uint64(1), src.Stats().Passes)
}

func newWaitScheduler() *waitScheduler {
	return &waitScheduler{waits: make(chan time.Duration, 16), release: make(chan struct{})}
}

func (s *waitScheduler) Wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	s.waits <- d

	select {
	case <-ctx.Done():
		return fmt.Errorf("test scheduler: %w", context.Cause(ctx))
	case <-s.release:
		return nil
	case <-wake:
		return nil
	}
}

func start(t *testing.T, src *polling.Source) *running {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	run := &running{out: make(chan flagsource.Event, 64), done: make(chan error, 1), cancel: cancel}

	go func() { run.done <- src.Run(ctx, run.out) }()

	t.Cleanup(cancel)

	return run
}

func (r *running) stop(t *testing.T) {
	t.Helper()

	r.cancel()
	require.NoError(t, <-r.done, "Run ends with its context and reports no error")
}

func TestSource_Run_PassesAndWaits(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter, c.PollInterval = sched, true, 10*time.Second
	})

	run := start(t, src)

	// the first pass runs at once, then the source waits one interval
	assert.Equal(t, 10*time.Second, <-sched.waits)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(drain(run.out)))

	// a pass that fails makes the next wait longer (the interval doubles), and tells at once that the place is incomplete
	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	sched.release <- struct{}{}

	assert.Equal(t, 20*time.Second, <-sched.waits)

	failedView := drain(run.out)
	require.Len(t, failedView, 1)
	assert.Equal(t, flagsource.KindPass, failedView[0].Kind)
	assert.Len(t, failedView[0].Incomplete, 1)
	assert.Equal(t, uint64(1), src.Stats().Failures)

	// the store is back: the wait is the interval again
	store.mu.Lock()
	store.failList = false
	store.mu.Unlock()

	sched.release <- struct{}{}

	assert.Equal(t, 10*time.Second, <-sched.waits)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(drain(run.out)))

	run.stop(t)
}

// TestSource_Run_BackoffCapBelowTheDoubledInterval: a cap below twice the interval is the wait after a failed pass.
func TestSource_Run_BackoffCapBelowTheDoubledInterval(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	store.failList, store.failErr = true, errDown
	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter, c.PollInterval, c.BackoffMax = sched, true, 10*time.Second, 15*time.Second
	})

	run := start(t, src)

	assert.Equal(t, 15*time.Second, <-sched.waits)

	run.stop(t)
}

// TestSource_Run_BackoffEdges: a huge interval does not wrap the base of the backoff to a negative one (the wait of a
// failed pass is the cap), and a negative cap is no cap (the waits double without a ceiling, as they always did).
func TestSource_Run_BackoffEdges(t *testing.T) {
	t.Parallel()

	huge := time.Duration(math.MaxInt64/2 + 1)
	capped := []time.Duration{polling.DefaultBackoffMax}
	doubling := []time.Duration{20 * time.Second, 40 * time.Second, 80 * time.Second}

	tests := []struct {
		name     string
		want     []time.Duration
		interval time.Duration
		limit    time.Duration
	}{
		{name: "an interval that doubles past the maximum", interval: huge, want: capped},
		{name: "the largest interval", interval: math.MaxInt64, want: capped},
		{name: "a negative cap", interval: 10 * time.Second, limit: -time.Second, want: doubling},
		{
			name: "a cap that stops the doubling", interval: 10 * time.Second, limit: 30 * time.Second,
			want: []time.Duration{20 * time.Second, 30 * time.Second},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sched := newWaitScheduler()
			store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			store.failList, store.failErr = true, errDown
			src := newSource(t, store, func(c *polling.Config) {
				c.Scheduler, c.DisableJitter, c.PollInterval, c.BackoffMax = sched, true, tt.interval, tt.limit
			})

			run := start(t, src)

			for i, want := range tt.want {
				if i > 0 {
					sched.release <- struct{}{}
				}

				assert.Equal(t, want, <-sched.waits)
			}

			run.stop(t)
		})
	}
}

// TestSource_Run_RefusedScheduleIsReturned: a schedule that the poller refuses is an error of Run, never a quiet end.
func TestSource_Run_RefusedScheduleIsReturned(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.PollInterval = -time.Second })

	err := src.Run(t.Context(), make(chan flagsource.Event, 4))

	require.ErrorIs(t, err, poller.ErrInterval)
}

func drain(out chan flagsource.Event) []flagsource.Event {
	var events []flagsource.Event

	for {
		select {
		case ev := <-out:
			events = append(events, ev)
		default:
			return events
		}
	}
}

func TestSource_RefreshAndNudge(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.Scheduler, c.DisableJitter = sched, true })

	run := start(t, src)

	<-sched.waits
	drain(run.out)

	// a refresh asks for a pass that starts after the call and returns when it ended
	store.put(fileA, flagFile(2))
	require.NoError(t, src.Refresh(t.Context()))
	assert.Equal(t, uint64(2), src.Stats().Passes)

	events := drain(run.out)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagFile(2), string(events[0].Files[0].Bytes))

	// a nudge asks for a pass too, and tells that it will run
	<-sched.waits

	store.put(fileA, flagFile(3))

	assert.True(t, src.Nudge())
	assert.Equal(t, polling.DefaultPollInterval, <-sched.waits)
	assert.Equal(t, uint64(3), src.Stats().Passes)

	// a source that waits after a failed pass takes a nudge too (the nudge is the evidence of a change), see
	// TestSource_Nudge_IsBoundedWhileBackingOff for the floor between two of them; a refresh runs as well
	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	require.Error(t, src.Refresh(t.Context()))
	<-sched.waits

	assert.True(t, src.Nudge())
	<-sched.waits

	run.stop(t)
}

// A request for a pass that came before a pass started is answered by that pass: no second pass is left behind.
func TestSource_NudgeIsAnsweredByThePassThatStartsAfterIt(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.Scheduler, c.DisableJitter = sched, true })

	require.True(t, src.Nudge())

	out := make(chan flagsource.Event, 64)

	require.NoError(t, src.Poll(t.Context(), out))
	assert.Equal(t, uint64(1), src.Stats().Passes)

	run := start(t, src)

	// the first pass of Run, and then it waits: the nudge was spent by the pass before, so nothing wakes it
	<-sched.waits
	assert.Equal(t, uint64(2), src.Stats().Passes)

	// a refresh runs one pass of its own, and the count is exact
	require.NoError(t, src.Refresh(t.Context()))
	assert.Equal(t, uint64(3), src.Stats().Passes)

	run.stop(t)
}

// An event is never dropped: a pass that finds the channel full waits for room, and ends with its context.
func TestSource_Poll_BackPressure(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	out := make(chan flagsource.Event)
	done := make(chan error, 1)

	go func() { done <- src.Poll(t.Context(), out) }()

	first := <-out
	assert.Equal(t, flagsource.KindSet, first.Kind)

	select {
	case err := <-done:
		require.FailNow(t, "the pass ended while an event was not taken", "%v", err)
	default:
	}

	assert.Equal(t, flagsource.KindPass, (<-out).Kind)
	require.NoError(t, <-done)
	assert.Equal(t, uint64(1), src.Stats().Passes)

	// a full channel and a context that ends: the pass stops with the error of the context and counts no pass
	ctx, cancel := context.WithCancel(t.Context())

	changed := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "b.yaml": setA})
	other := newSource(t, changed, nil)

	go func() { done <- other.Poll(ctx, make(chan flagsource.Event)) }()

	cancel()

	require.ErrorIs(t, <-done, context.Canceled)
	assert.Equal(t, uint64(0), other.Stats().Passes)
}

func TestSource_SetSources(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		fileA: flagFile(1), setsPrefix + "a.yaml": setA, "other/b.yaml": setA,
	})
	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

	// a source on a connection that is not known is refused and nothing changes
	_, err = src.SetSources([]polling.SourceSpec{{Connection: "elsewhere"}})
	require.ErrorIs(t, err, polling.ErrUnknownConnection)

	// the same places are no change
	changed, err := src.SetSources([]polling.SourceSpec{sourceSpec()})
	require.NoError(t, err)
	assert.False(t, changed)

	// the new places are used by the next pass: the flag set file below the old place is gone
	changed, err = src.SetSources([]polling.SourceSpec{{Connection: connSrc, Prefix: "other"}})
	require.NoError(t, err)
	assert.True(t, changed)

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindGone, flagsource.KindPass}, kinds(events))
}

// A second Run while one runs is refused, and a Run that ended can be started again.
func TestSource_Run_Twice(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.Scheduler, c.DisableJitter = sched, true })

	run := start(t, src)

	<-sched.waits

	require.ErrorIs(t, src.Run(t.Context(), make(chan flagsource.Event, 4)), polling.ErrRunning)

	run.stop(t)

	again := start(t, src)

	<-sched.waits

	again.stop(t)
}

func (g *gateLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	page, err := g.memStore.List(ctx, req)

	g.once.Do(func() {
		close(g.listed)

		select {
		case <-g.open:
		case <-ctx.Done():
		}
	})

	return page, err
}

// A Refresh made while a pass is past its listing is not answered by that pass: a pass that starts after the call
// answers it, and what it reports includes a write made before the call.
func TestSource_Refresh_IsNotAnsweredByAPassPastItsListing(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA, fileB: flagFile(2)})
	gate := &gateLister{memStore: store, listed: make(chan struct{}), open: make(chan struct{})}

	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter = sched, true
		c.Backends = map[string]polling.Backend{connSrc: {Store: store, Lister: gate}}
	})

	run := start(t, src)

	// the first pass of Run has listed one flag set file and is held there
	<-gate.listed

	// a write before the refresh: only a listing that starts after it sees the second flag set file
	store.put(setsPrefix+"b.yaml", setB)

	refreshed := make(chan error, 1)

	go func() { refreshed <- src.Refresh(t.Context()) }()

	close(gate.open)

	require.NoError(t, <-refreshed)

	// the refresh ended with a second pass, not with the one that was held
	assert.Equal(t, uint64(2), src.Stats().Passes)

	var presents []int

	for len(run.out) > 0 {
		if ev := <-run.out; ev.Kind == flagsource.KindPass {
			presents = append(presents, len(ev.Present))
		}
	}

	assert.Equal(t, []int{1, 2}, presents, "the held pass saw one flag set file, the pass after the refresh saw both")

	run.stop(t)
}

// The failure of an HTTP store that the flag set names holds neither the value of its header nor the path of the
// request: not the events, not the status, not the log.
func TestSource_Poll_ErrorsOfAnHTTPStoreHoldNoSecret(t *testing.T) {
	t.Parallel()

	const (
		marker     = "tok-3a9f-do-not-print"
		markerPath = "private-9c41-path"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down "+marker, http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	store, err := httpstore.New(&httpstore.Config{
		BaseURL: srv.URL + "/" + markerPath, Headers: map[string]string{"Authorization": "Bearer " + marker},
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		DialContext:      nil,
		RoundTripper:     nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Client:           nil,
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		CABundlePEM:      nil,
		ConnectTimeout:   0,
		HeaderTimeout:    0,
		RequestTimeout:   0,
		MaxRetryAfter:    0,
		MaxRedirects:     0,
		MinTLSVersion:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false,
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	var logged bytes.Buffer

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{"web": {Store: store}},
		Default: &flagsource.SetFile{
			APIKeys: []string{"k"},
			Flags:   []flagsource.Entry{{Connection: "web", Key: "flags/a.yaml"}},
		},
		Logger: slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	require.NoError(t, err)

	events, passErr := pass(t, src)
	require.ErrorIs(t, passErr, polling.ErrPass)

	status, err := json.Marshal(src.Stats(), jsonkit.Wire())
	require.NoError(t, err)

	assert.NotEmpty(t, logged.String(), "the failure is logged")

	for name, out := range map[string]string{
		"events": fmt.Sprintf("%+v", events), "status": string(status), "log": logged.String(),
		"error": passErr.Error(), "verb": fmt.Sprintf("%+v", src.Stats()),
	} {
		assert.NotContains(t, out, marker, name)
		assert.NotContains(t, out, markerPath, name)
	}
}

func (s *tracedStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	_, span := s.tracer.Start(ctx, "store.get", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	return s.memStore.Get(ctx, req)
}

func (s *tracedStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if s.onList != nil {
		s.onList()
	}

	_, span := s.tracer.Start(ctx, "store.list", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	return s.memStore.List(ctx, req)
}

func spanAttributes(span sdktrace.ReadOnlySpan) map[string]string {
	out := map[string]string{}

	for _, kv := range span.Attributes() {
		out[string(kv.Key)] = kv.Value.String()
	}

	return out
}

func TestSource_Poll_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantResult string
		wantStatus codes.Code
		failList   bool
		failGet    bool
		wantErr    bool
	}{
		{name: "a pass that worked", wantResult: "ok", wantStatus: codes.Unset},
		{
			name: "a pass that cannot list fails", failList: true, wantResult: resultFailed,
			wantStatus: codes.Error, wantErr: true,
		},
		{
			name: "a pass that cannot read is incomplete", failGet: true, wantResult: "incomplete",
			wantStatus: codes.Error, wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			mem := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			mem.failList, mem.failGet, mem.failErr = tt.failList, tt.failGet, errDown

			store := &tracedStore{memStore: mem, tracer: provider.Tracer("test")}

			src, err := polling.New(&polling.Config{
				Backends:    map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
				Sources:     []polling.SourceSpec{sourceSpec()},
				Concurrency: 2,
				Tracing:     tracing.New(provider, nil, nil),
			})
			require.NoError(t, err)

			_, err = pass(t, src)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			ended := sink.Ended()

			passes := spansNamed(ended, spanPoll)

			require.NotEmpty(t, passes, "a pass has a span")

			parent := passes[len(passes)-1]
			assert.Equal(t, trace.SpanKindInternal, parent.SpanKind())
			assert.False(t, parent.Parent().IsValid(), "the pass is the root of its trace")
			assert.Equal(t, tt.wantStatus, parent.Status().Code)

			attrs := spanAttributes(parent)
			assert.Equal(t, tt.wantResult, attrs["semaphore.flagsource.result"])
			assert.Equal(t, `["src"]`, attrs["semaphore.flagsource.connections"])
			assert.Equal(t, `["`+setsPrefix+`"]`, attrs["semaphore.flagsource.prefixes"])

			if tt.wantResult != "failed" {
				assert.Equal(t, "1", attrs["semaphore.flagsource.listed"])
			}

			assert.Positive(t, requestsUnder(t, ended, parent))
		})
	}
}

// spansNamed are the spans with the name.
func spansNamed(ended []sdktrace.ReadOnlySpan, name string) []sdktrace.ReadOnlySpan {
	var found []sdktrace.ReadOnlySpan

	for _, span := range ended {
		if span.Name() == name {
			found = append(found, span)
		}
	}

	return found
}

// requestsUnder checks that every store request span is a child of the parent in its trace, and counts them.
func requestsUnder(t *testing.T, ended []sdktrace.ReadOnlySpan, parent sdktrace.ReadOnlySpan) int {
	t.Helper()

	requests := 0

	for _, span := range ended {
		if span.Name() == "store.list" || span.Name() == "store.get" {
			requests++

			assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID(), "no orphan request")
			assert.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
		}
	}

	return requests
}

// A source without providers builds no span object: nothing is recorded, and the answers are the same.
func TestSource_Poll_TracingOff(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(cfg *polling.Config) { cfg.Tracing = tracing.Providers{} })

	events, err := pass(t, src)
	require.NoError(t, err)
	assert.Len(t, events, 2)
}
