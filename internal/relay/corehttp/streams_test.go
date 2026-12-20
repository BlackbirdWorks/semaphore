package corehttp_test

import (
	"bufio"
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const labelKey = "corehttp_streams"

// delivery is what a stream service was asked to send.
type delivery struct {
	diff notifier.DiffCache
	name string
	// snapshot is the order the service was given
	snapshot uint64
}

// fakeWebsocket is a websocket service whose deliveries wait for the gate: a client that stopped reading.
type fakeWebsocket struct {
	stream.WebsocketService

	gate    chan struct{}
	entered chan string
	got     chan delivery
	closed  chan struct{}
	once    sync.Once
	// closeOnce makes Close idempotent, as the service is
	closeOnce sync.Once
}

func newFakeWebsocket(t *testing.T, gated bool) *fakeWebsocket {
	t.Helper()

	fake := &fakeWebsocket{
		gate: make(chan struct{}), entered: make(chan string, 64), got: make(chan delivery, 64),
		closed: make(chan struct{}),
	}
	if !gated {
		fake.open()
	}

	// the gate opens before the test ends, whatever failed
	t.Cleanup(fake.open)

	return fake
}

func (f *fakeWebsocket) BroadcastChange(name string, snapshot uint64, diff notifier.DiffCache) {
	f.entered <- name

	<-f.gate

	f.got <- delivery{name: name, diff: diff, snapshot: snapshot}
}

func (f *fakeWebsocket) Close(context.Context) error {
	f.closeOnce.Do(func() { close(f.closed) })

	return nil
}

func (*fakeWebsocket) WaitIdle(context.Context) error { return nil }

func (f *fakeWebsocket) open() { f.once.Do(func() { close(f.gate) }) }

// fakeSSE records the deliveries at once.
type fakeSSE struct {
	stream.SSEService

	gate    chan struct{}
	entered chan string
	got     chan delivery
	closed  chan struct{}
	once    sync.Once
	// closeOnce makes Close idempotent, like the service.
	closeOnce sync.Once
}

func newFakeSSE(t *testing.T, gated bool) *fakeSSE {
	t.Helper()

	fake := &fakeSSE{
		gate: make(chan struct{}), entered: make(chan string, 64), got: make(chan delivery, 64),
		closed: make(chan struct{}),
	}
	if !gated {
		fake.open()
	}

	t.Cleanup(fake.open)

	return fake
}

func (f *fakeSSE) BroadcastConfigChange(name string, config stream.ConfigIdentity) error {
	f.entered <- name

	<-f.gate

	f.got <- delivery{name: name, snapshot: config.Snapshot}

	return nil
}

func (f *fakeSSE) Close(context.Context) error {
	f.closeOnce.Do(func() { close(f.closed) })

	return nil
}

func (f *fakeSSE) open() { f.once.Do(func() { close(f.gate) }) }

func newStreams(t *testing.T, label string, socket *fakeWebsocket, sse *fakeSSE) *corehttp.Streams {
	t.Helper()

	return corehttp.NewStreamsWith(&corehttp.StreamsConfig{
		Websocket: socket, SSE: sse, Label: label,
	})
}

// closeStreams closes the streams in a cleanup, where the context of the test is over; the wait is bounded.
func closeStreams(t *testing.T, streams *corehttp.Streams) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), waitBound)
	defer cancel()

	require.NoError(t, streams.Close(ctx))
}

func added(set, key string, flag flagdef.Flag) flagruntime.Change {
	return flagruntime.Change{FlagSet: set, Diff: notifier.DiffCache{Added: map[string]flagdef.Flag{key: flag}}}
}

//nolint:ireturn // the type parameter
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()

	select {
	case v := <-ch:
		return v
	case <-time.After(waitBound):
		require.FailNow(t, "timed out waiting for "+what)
	}

	var zero T

	return zero
}

// labelled returns the goroutines that carry the label value right now.
func labelled(value string) []string {
	var left []string

	var profile bytes.Buffer

	_ = pprof.Lookup("goroutine").WriteTo(&profile, 1)

	for group := range strings.SplitSeq(profile.String(), "\n\n") {
		for line := range strings.SplitSeq(group, "\n") {
			raw, found := strings.CutPrefix(line, "# labels: ")
			if !found {
				continue
			}

			var labels map[string]string
			if jsonv2.Unmarshal([]byte(raw), &labels, jsonkit.Lenient()) == nil &&
				strings.HasPrefix(labels[labelKey], value) {
				left = append(left, group)
			}
		}
	}

	return left
}

// assertNoLabelled waits, bounded, for the last goroutine of the label to end: a worker whose Close was cut short
// ends a moment after the signal that the test waited for.
func assertNoLabelled(t *testing.T, value, msg string) {
	t.Helper()

	assert.Eventually(t, func() bool { return len(labelled(value)) == 0 }, waitBound, time.Millisecond, msg)
}

func TestStreams_SlowWebsocketDoesNotBlock(t *testing.T) {
	t.Parallel()

	const label = "slow-websocket"

	socket, sse := newFakeWebsocket(t, true), newFakeSSE(t, false)
	streams := newStreams(t, label, socket, sse)

	flag := &flagdef.InternalFlag{}

	// the websocket worker is inside a delivery that does not return
	streams.Broadcast(added("a", "f", flag))
	assert.Equal(t, "a", recv(t, socket.entered, "the websocket delivery"))

	// the core is not held: Broadcast returns, and the SSE clients still hear of every change
	streams.Broadcast(added("b", "f", flag))
	streams.Broadcast(added("c", "f", flag))

	for _, want := range []string{"a", "b", "c"} {
		assert.Equal(t, want, recv(t, sse.got, "the SSE delivery").name)
	}

	// Close is bounded by its context although a socket write is stuck, and says so
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := streams.Close(ctx)
	require.ErrorIs(t, err, corehttp.ErrNotStopped)
	require.ErrorIs(t, err, context.Canceled)

	// the stuck write returns: the worker ends, closes its service, and no goroutine is left
	socket.open()
	recv(t, socket.closed, "the websocket service to be closed")
	recv(t, sse.closed, "the SSE service to be closed")
	assertNoLabelled(t, label, "no worker goroutine is left")
}

func TestStreams_CloseWhenIdle(t *testing.T) {
	t.Parallel()

	const label = "idle"

	socket, sse := newFakeWebsocket(t, false), newFakeSSE(t, false)
	streams := newStreams(t, label, socket, sse)

	streams.Broadcast(added("a", "f", &flagdef.InternalFlag{}))
	assert.Equal(t, "a", recv(t, socket.got, "the websocket delivery").name)
	assert.Equal(t, "a", recv(t, sse.got, "the SSE delivery").name)

	require.NoError(t, streams.Close(t.Context()))
	recv(t, socket.closed, "the websocket service to be closed")
	recv(t, sse.closed, "the SSE service to be closed")
	assert.Empty(t, labelled(label))

	// a change after Close is dropped without a worker
	streams.Broadcast(added("b", "f", &flagdef.InternalFlag{}))
	assert.Empty(t, sse.got)
	require.NoError(t, streams.Close(t.Context()), "closing twice is fine")

	// a change without a diff is not queued at all
	empty := corehttp.NewStreamsWith(
		&corehttp.StreamsConfig{Websocket: newFakeWebsocket(t, false), SSE: newFakeSSE(t, false)},
	)
	empty.Broadcast(flagruntime.Change{FlagSet: "none"})
	require.NoError(t, empty.Close(t.Context()))
}

func TestStreams_ManyFlagSetsWaitWithoutLoss(t *testing.T) {
	t.Parallel()

	const label = "overflow"

	socket, sse := newFakeWebsocket(t, true), newFakeSSE(t, false)
	streams := newStreams(t, label, socket, sse)

	flag := &flagdef.InternalFlag{}

	streams.Broadcast(added("a", "f", flag))
	recv(t, socket.entered, "the websocket delivery")

	// every flag set waits for the busy worker; none is dropped, and the waiting changes of one set merge
	for _, name := range []string{"b", "c", "d", "e", "d"} {
		streams.Broadcast(added(name, "f", flag))
	}

	assert.Zero(t, streams.Dropped())

	socket.open()

	order := make([]string, 0, 5)
	for range 5 {
		order = append(order, recv(t, socket.got, "a websocket delivery").name)
	}

	assert.Equal(t, []string{"a", "b", "c", "d", "e"}, order)

	require.NoError(t, streams.Close(t.Context()))
	assert.Empty(t, labelled(label))
}

// TestStreams_MergeKeepsTheNetEffect: changes of one flag set that wait together reach the websocket as one diff
// that has the effect of all of them.
func TestStreams_MergeKeepsTheNetEffect(t *testing.T) {
	t.Parallel()

	// the flags differ in what a client sees: a change between flags that look alike to clients is not told
	one, two := &flagdef.InternalFlag{Version: new("1")}, &flagdef.InternalFlag{Version: new("2")}
	three := &flagdef.InternalFlag{Version: new("3")}
	names := map[flagdef.Flag]string{one: "one", two: "two", three: "three"}

	addOf := func(f flagdef.Flag) notifier.DiffCache {
		return notifier.DiffCache{Added: map[string]flagdef.Flag{"k": f}}
	}
	delOf := func(f flagdef.Flag) notifier.DiffCache {
		return notifier.DiffCache{Deleted: map[string]flagdef.Flag{"k": f}}
	}
	updOf := func(before, after flagdef.Flag) notifier.DiffCache {
		return notifier.DiffCache{Updated: map[string]notifier.DiffUpdated{"k": {Before: before, After: after}}}
	}

	tests := []struct {
		// want is the net effect on k: "" none, "added:two", "deleted:one", "updated:one>three".
		want  string
		name  string
		steps []notifier.DiffCache
	}{
		{name: "added then updated", steps: []notifier.DiffCache{addOf(one), updOf(one, two)}, want: "added:two"},
		{name: "updated twice", steps: []notifier.DiffCache{updOf(one, two), updOf(two, three)},
			want: "updated:one>three"},
		{name: "updated then deleted", steps: []notifier.DiffCache{updOf(one, two), delOf(two)}, want: "deleted:one"},
		{name: "deleted then added", steps: []notifier.DiffCache{delOf(one), addOf(two)}, want: "updated:one>two"},
		{name: "added then deleted", steps: []notifier.DiffCache{addOf(one), delOf(one)}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			socket, sse := newFakeWebsocket(t, true), newFakeSSE(t, false)
			streams := newStreams(t, "merge-"+tt.name, socket, sse)

			t.Cleanup(func() { closeStreams(t, streams) })

			streams.Broadcast(added("blocker", "b", one))
			recv(t, socket.entered, "the websocket delivery")

			for _, diff := range tt.steps {
				streams.Broadcast(flagruntime.Change{FlagSet: "x", Diff: diff})
			}

			streams.Broadcast(added("marker", "m", one))
			socket.open()

			assert.Equal(t, "blocker", recv(t, socket.got, "the blocker").name)

			got := ""

			for next := recv(t, socket.got, "a delivery"); next.name != "marker"; next = recv(t, socket.got, "a delivery") {
				require.Equal(t, "x", next.name)

				switch {
				case len(next.diff.Added) == 1:
					got = "added:" + names[next.diff.Added["k"]]
				case len(next.diff.Deleted) == 1:
					got = "deleted:" + names[next.diff.Deleted["k"]]
				case len(next.diff.Updated) == 1:
					upd := next.diff.Updated["k"]
					got = "updated:" + names[upd.Before] + ">" + names[upd.After]
				}
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

// capped is a source whose exporters accept a number of events and then refuse: a full queue.
type capped struct {
	*relaycore.Core

	mu     sync.Mutex
	budget int
}

func (c *capped) CollectClient(event events.Event) bool { return c.Collect(event) }

func (c *capped) Collect(events.Event) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.budget == 0 {
		return false
	}

	c.budget--

	return true
}

func (c *capped) remaining() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.budget
}

// TestServer_CollectorCountsOnlyAcceptedEvents: the collector answers 200 with the number of events that the exporters
// took, the schema has that field; the v1 answer (every event) is the one the equivalence cases pin.
func TestServer_CollectorCountsOnlyAcceptedEvents(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	source := &capped{Core: rig.core, budget: 2}
	srv, err := corehttp.New(source, &corehttp.Config{Settings: &api.Settings{
		Version:                  "",
		Mode:                     "",
		Host:                     "",
		MonitoringHost:           nil,
		UnixSocketMode:           nil,
		UnixSocketPath:           "",
		WebsocketAllowedOrigins:  nil,
		TLS:                      nil,
		MonitoringTLS:            nil,
		OfrepEventStream:         ofrep.EventStream{},
		Telemetry:                opentelemetry.Settings{},
		ValidateFlags:            semaphore.ValidateFlagsLimits{},
		EvaluationMaxBodyBytes:   0,
		CollectorMaxBodyBytes:    0,
		ConfigSyncMinInterval:    0,
		CollectorMaxEvents:       0,
		InProcessEvaluation:      false,
		AllowContextDateTime:     false,
		DisableSSE:               false,
		DisableWebsocket:         false,
		WebsocketPingInterval:    0,
		Port:                     0,
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}, Streams: rig.streams})
	require.NoError(t, err)

	event := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
		`"key":"bool-flag","variation":"v",` +
		`"value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}`
	body := `{"events":[` + event + `,` + event + `,` + event + `]}`

	status, _, out := do(t, http.MethodPost, serve(t, &srv)+pathCollector, body, keyHeader(tenantKey))
	assert.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"ingestedContentCount":2}`, string(out))
	assert.Zero(t, source.remaining())
}

func TestNew_RequiresStreams(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	_, err := corehttp.New(rig.core, &corehttp.Config{Settings: &api.Settings{
		Version:                  "",
		Mode:                     "",
		Host:                     "",
		MonitoringHost:           nil,
		UnixSocketMode:           nil,
		UnixSocketPath:           "",
		WebsocketAllowedOrigins:  nil,
		TLS:                      nil,
		MonitoringTLS:            nil,
		OfrepEventStream:         ofrep.EventStream{},
		Telemetry:                opentelemetry.Settings{},
		ValidateFlags:            semaphore.ValidateFlagsLimits{},
		EvaluationMaxBodyBytes:   0,
		CollectorMaxBodyBytes:    0,
		ConfigSyncMinInterval:    0,
		CollectorMaxEvents:       0,
		InProcessEvaluation:      false,
		AllowContextDateTime:     false,
		DisableSSE:               false,
		DisableWebsocket:         false,
		WebsocketPingInterval:    0,
		Port:                     0,
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}})
	require.ErrorIs(t, err, corehttp.ErrNoStreams)
}

// TestStreams_UndoneChangeStillTellsSSE: a flag added and removed while the change waits sends the SSE client one
// event (it may have fetched the flag meanwhile) and the websocket client none (the net diff is empty).
func TestStreams_UndoneChangeStillTellsSSE(t *testing.T) {
	t.Parallel()

	socket, sse := newFakeWebsocket(t, true), newFakeSSE(t, true)
	streams := newStreams(t, "undone", socket, sse)

	t.Cleanup(func() { closeStreams(t, streams) })

	flag := &flagdef.InternalFlag{}

	streams.Broadcast(added("blocker", "b", flag))
	recv(t, socket.entered, "the websocket delivery")
	recv(t, sse.entered, "the SSE delivery")

	streams.Broadcast(added("x", "k", flag))
	streams.Broadcast(flagruntime.Change{
		FlagSet: "x", Diff: notifier.DiffCache{Deleted: map[string]flagdef.Flag{"k": flag}},
	})
	streams.Broadcast(added("marker", "m", flag))

	socket.open()
	sse.open()

	collect := func(ch <-chan delivery) []string {
		var names []string

		for next := recv(t, ch, "a delivery"); next.name != "marker"; next = recv(t, ch, "a delivery") {
			names = append(names, next.name)
		}

		return names
	}

	assert.Equal(t, []string{"blocker", "x"}, collect(sse.got), "SSE: the blocker and exactly one event for x")
	assert.Equal(t, []string{"blocker"}, collect(socket.got), "websocket: no message for an undone change")
}

// TestServer_CollectorCountsOnlyIngestedFeatureEvents: on a core an event that fails conversion is not ingested, and an
// event that the full queue refuses is not either.
func TestServer_CollectorCountsOnlyIngestedFeatureEvents(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	source := &capped{Core: rig.core, budget: 1}
	srv, err := corehttp.New(source, &corehttp.Config{Settings: &api.Settings{
		Version:                  "",
		Mode:                     "",
		Host:                     "",
		MonitoringHost:           nil,
		UnixSocketMode:           nil,
		UnixSocketPath:           "",
		WebsocketAllowedOrigins:  nil,
		TLS:                      nil,
		MonitoringTLS:            nil,
		OfrepEventStream:         ofrep.EventStream{},
		Telemetry:                opentelemetry.Settings{},
		ValidateFlags:            semaphore.ValidateFlagsLimits{},
		EvaluationMaxBodyBytes:   0,
		CollectorMaxBodyBytes:    0,
		ConfigSyncMinInterval:    0,
		CollectorMaxEvents:       0,
		InProcessEvaluation:      false,
		AllowContextDateTime:     false,
		DisableSSE:               false,
		DisableWebsocket:         false,
		WebsocketPingInterval:    0,
		Port:                     0,
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}, Streams: rig.streams})
	require.NoError(t, err)

	valid := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,` +
		`"key":"bool-flag","variation":"v",` +
		`"value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}`
	broken := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,"key":{"a":1}}`
	body := `{"events":[` + valid + `,` + broken + `,` + valid + `]}`

	status, _, out := do(t, http.MethodPost, serve(t, &srv)+pathCollector, body, keyHeader(tenantKey))
	assert.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"ingestedContentCount":1}`, string(out), "one accepted, one broken, one refused")
	assert.Zero(t, source.remaining())
}

var errRefreshBoom = errors.New("boom")

// refreshSource is a source of the adapter whose refresh answers what the test says.
type refreshSource struct {
	corehttp.NoWork

	err    error
	holder *flagruntime.Holder
	result relaycore.RefreshResult
}

func (s *refreshSource) Holder() *flagruntime.Holder     { return s.holder }
func (*refreshSource) Evaluator() *flagruntime.Evaluator { return nil }
func (*refreshSource) Status() relaycore.Status          { return relaycore.Status{} }
func (*refreshSource) Collect(events.Event) bool         { return false }
func (*refreshSource) CollectClient(events.Event) bool   { return false }
func (*refreshSource) DropNotPublic(int)                 {}
func (s *refreshSource) Refresh(context.Context) (relaycore.RefreshResult, error) {
	return s.result, s.err
}

// The adapter answers a refresh with what the poll found and what the engine decided, and tells a relay that does not
// poll from any other failure.
func TestAdapter_Refresh(t *testing.T) {
	t.Parallel()

	rejected := flagruntime.Reload{
		Outcome:    flagruntime.OutcomeRejected,
		Code:       flagruntime.CodeBuildFailed,
		Generation: 5,
	}
	applied := flagruntime.Reload{Outcome: flagruntime.OutcomeApplied, Generation: 4}

	tests := []struct {
		wantErr error
		name    string
		want    service.RefreshOutcome
		source  refreshSource
	}{
		{
			name: "applied",
			source: refreshSource{result: relaycore.RefreshResult{
				Poll:   relaycore.PollResult{Result: service.PollUpdated, Generation: 4, Changed: true},
				Engine: applied, Running: 4,
			}},
			want: service.RefreshOutcome{
				Result: service.PollUpdated, Generation: 4, Changed: true, Applied: true, AppliedGeneration: 4,
			},
		},
		{
			name: "rejected by the engine",
			source: refreshSource{result: relaycore.RefreshResult{
				Poll:   relaycore.PollResult{Result: service.PollUpdated, Generation: 5, Changed: true},
				Engine: rejected, Running: 4,
			}},
			want: service.RefreshOutcome{
				Result: service.PollUpdated, Generation: 5, Changed: true, Applied: false, AppliedGeneration: 4,
				Rejection: flagruntime.CodeBuildFailed,
			},
		},
		{
			name:    "the reader does not poll",
			source:  refreshSource{err: service.ErrNotPolling},
			wantErr: service.ErrNotPolling,
		},
		{name: "another failure", source: refreshSource{err: errRefreshBoom}, wantErr: errRefreshBoom},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := tt.source
			source.holder = flagruntime.NewHolder()

			got, err := corehttp.NewAdapter(&source).Refresh(t.Context())
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				if errors.Is(tt.wantErr, errRefreshBoom) {
					assert.NotErrorIs(t, err, service.ErrNotPolling)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func publicRuntime(present bool) *flagruntime.Runtime {
	rt := &flagruntime.Runtime{Status: &flagruntime.Status{}}
	if present {
		rt.Public = &flagruntime.FlagSet{Name: flagruntime.PublicName}
	}

	return rt
}

// Revalidate closes the streams of the clients without a key when the runtime has no public flags, and keeps them while
// it has. The clients with a key stay, and the counts say who is connected.
func TestStreams_Revalidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		runtime       *flagruntime.Runtime
		name          string
		wantWebsocket int
		cancelled     bool
	}{
		{name: "no public flags", runtime: publicRuntime(false), wantWebsocket: 1},
		{name: "public flags", runtime: publicRuntime(true), wantWebsocket: 2},
		{name: "no public flags, cancelled round", runtime: publicRuntime(false), cancelled: true, wantWebsocket: 1},
		{name: "public flags, cancelled round", runtime: publicRuntime(true), cancelled: true, wantWebsocket: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			websockets, sse := stream.NewWebsocketBroker(stream.WithFlagDetails(true)), stream.NewSSEBroker()
			streams := corehttp.NewStreamsWith(
				&corehttp.StreamsConfig{Websocket: websockets, SSE: sse, Label: t.Name()},
			)

			t.Cleanup(func() { _ = streams.Close(context.Background()) })

			anonymous := &noopConn{}
			websockets.RegisterAnonymous(anonymous, flagruntime.PublicName)
			websockets.Baseline(anonymous, 0)
			websockets.Register(&noopConn{}, "a")

			require.Equal(t, corehttp.ClientCounts{Websocket: 2, SSE: 0}, streams.Connected())

			ctx, cancel := context.WithCancel(t.Context())
			if tt.cancelled {
				cancel()
			}

			defer cancel()

			streams.Revalidate(ctx, tt.runtime)

			assert.Equal(t, corehttp.ClientCounts{Websocket: tt.wantWebsocket, SSE: 0}, streams.Connected())
		})
	}
}

// noopConn is a websocket connection that takes everything.
type noopConn struct{ _ byte }

func (*noopConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error { return nil }
func (*noopConn) Close() error                                                  { return nil }

// gatedWebsocket is a websocket service whose delivery waits for the test: it records the flag sets it was asked to
// broadcast, the way a service does when its clients do not read.
type gatedWebsocket struct {
	stream.WebsocketService

	entered chan string
	release chan struct{}
	sent    []string
	mu      sync.Mutex
}

func (g *gatedWebsocket) BroadcastChange(flagset string, _ uint64, diff notifier.DiffCache) {
	g.entered <- flagset

	<-g.release

	g.mu.Lock()
	g.sent = append(g.sent, flagset+":"+strings.Join(slices.Sorted(maps.Keys(diff.Added)), ","))
	g.mu.Unlock()
}

func (*gatedWebsocket) DisconnectAnonymous(string) {}

func (*gatedWebsocket) DisconnectRevoked(stream.KeyRoutes) []func() { return nil }
func (*gatedWebsocket) DisconnectFlagSet(string) []func()           { return nil }
func (*gatedWebsocket) Close(context.Context) error                 { return nil }

func (*gatedWebsocket) WaitIdle(context.Context) error { return nil }

func (g *gatedWebsocket) delivered() []string {
	g.mu.Lock()
	defer g.mu.Unlock()

	return slices.Clone(g.sent)
}

func publicChange(generation uint64, flag string) flagruntime.Change {
	return flagruntime.Change{
		FlagSet: flagruntime.PublicName, Generation: generation,
		Diff: notifier.DiffCache{Added: map[string]flagdef.Flag{flag: &flagdef.InternalFlag{}}},
	}
}

// What waits for the clients without a key when their access is withdrawn is dropped with them: a client that does not
// read leaves a public diff queued, the public flags are withdrawn and come back, and nothing queued before the
// withdrawal is delivered to the clients of the new public flags.
func TestStreams_QueuedPublicChangesDieWithTheWithdrawal(t *testing.T) {
	t.Parallel()

	gated := &gatedWebsocket{entered: make(chan string, 8), release: make(chan struct{})}
	streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
		Websocket: gated, SSE: stream.NewSSEBroker(), Label: t.Name(),
	})

	t.Cleanup(func() {
		close(gated.release)

		_ = streams.Close(context.Background())
	})

	other := flagruntime.Change{
		FlagSet: "other", Generation: 1,
		Diff: notifier.DiffCache{Added: map[string]flagdef.Flag{"g": &flagdef.InternalFlag{}}},
	}

	// the worker takes the change of another flag set and waits on its client; the public change queues behind it
	streams.Broadcast(other)
	assert.Equal(t, "other", gated.awaitEntered(t), "the worker is held on the change of another flag set")

	streams.Broadcast(publicChange(2, "old"))

	// the public flags are withdrawn: the queued change goes, and so does the deletion that follows
	streams.Revalidate(t.Context(), publicRuntime(false))
	streams.Broadcast(publicChange(3, "dropped"))

	// they come back with another flag set: the new change is delivered, the old one never is
	streams.Revalidate(t.Context(), publicRuntime(true))
	streams.Broadcast(publicChange(4, "new"))

	gated.releaseOne(t) // the delivery of the other flag set ends

	assert.Equal(t, flagruntime.PublicName, gated.awaitEntered(t), "the change of the new public flags")

	gated.releaseOne(t)

	require.Eventually(t, func() bool { return len(gated.delivered()) == 2 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []string{"other:g", flagruntime.PublicName + ":new"}, gated.delivered(),
		"one public change reached the clients, with the flag of the new public flags only")
}

// awaitEntered waits for the worker to enter the next delivery and returns the flag set of it.
func (g *gatedWebsocket) awaitEntered(t *testing.T) string {
	t.Helper()

	select {
	case flagset := <-g.entered:
		return flagset
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the worker did not enter a delivery")
	}

	return ""
}

// releaseOne ends the delivery the worker is held in.
func (g *gatedWebsocket) releaseOne(t *testing.T) {
	t.Helper()

	select {
	case g.release <- struct{}{}:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no delivery was waiting to end")
	}
}

const (
	keyedSetA   = "set-a"
	keyedSetB   = "set-b"
	keyedBound  = 5 * time.Second
	keyOld      = "key-old"
	keyNew      = "key-new"
	keyOther    = "key-other"
	connOld     = "old"
	connOther   = "other"
	connWithout = "without"
)

// keyedRuntime is a runtime that routes the keys to the flag sets (key to flag set name).
func keyedRuntime(routes map[string]string) *flagruntime.Runtime {
	built := &flagruntime.Runtime{Status: &flagruntime.Status{}, ByKey: map[string]*flagruntime.FlagSet{}}

	for key, set := range routes {
		built.ByKey[key] = &flagruntime.FlagSet{Name: set}
	}

	return built
}

// registerKeyed registers a connection of the flag set keyedSetA with a key and activates it, as the handler does.
func registerKeyed(t *testing.T, svc *stream.WebsocketBroker, conn stream.WebsocketConnector, key string) {
	t.Helper()

	svc.RegisterKeyed(conn, keyedSetA, key)
	require.True(t, svc.Activate(conn))
	svc.Baseline(conn, 0)
}

// closeSignal is a websocket connection that tells when it is closed, and can hold its close.
type closeSignal struct {
	closed chan struct{}
	hold   chan struct{}
}

func (*closeSignal) WritePrepared(*websocket.PreparedMessage, time.Duration) error { return nil }

func (c *closeSignal) Close() error {
	if c.hold != nil {
		<-c.hold
	}

	close(c.closed)

	return nil
}

func newCloseSignal() *closeSignal { return &closeSignal{closed: make(chan struct{})} }

// Revalidate closes the streams of the keys that do not route to their flag set anymore, with the same rights as a new
// request: a removed key, a withdrawn flag set and a key that moved go; a key that is still valid stays, so a rotation
// with an overlap window disconnects nobody.
func TestStreams_RevalidateKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		routes      map[string]string
		name        string
		wantRevoked []string
	}{
		{
			name:        "the key is removed, another key of the flag set stays",
			routes:      map[string]string{keyOther: keyedSetA},
			wantRevoked: []string{connOld},
		},
		{
			name:        "the flag set is withdrawn",
			routes:      map[string]string{},
			wantRevoked: []string{connOld, connOther},
		},
		{
			name:        "a rotation with an overlap disconnects nobody",
			routes:      map[string]string{keyOld: keyedSetA, keyNew: keyedSetA, keyOther: keyedSetA},
			wantRevoked: nil,
		},
		{
			name:        "the rotation ends",
			routes:      map[string]string{keyNew: keyedSetA, keyOther: keyedSetA},
			wantRevoked: []string{connOld},
		},
		{
			name:        "the key moves to another flag set",
			routes:      map[string]string{keyOld: keyedSetB, keyOther: keyedSetA},
			wantRevoked: []string{connOld},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			websockets := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
				Websocket: websockets, SSE: stream.NewSSEBroker(), Label: t.Name(),
			})

			t.Cleanup(func() { _ = streams.Close(context.Background()) })

			conns := map[string]*closeSignal{
				connOld: newCloseSignal(), connOther: newCloseSignal(), connWithout: newCloseSignal(),
			}
			registerKeyed(t, websockets, conns[connOld], keyOld)
			registerKeyed(t, websockets, conns[connOther], keyOther)
			websockets.Register(conns[connWithout], keyedSetA)

			streams.Revalidate(t.Context(), keyedRuntime(tt.routes))

			assert.Equal(t, 3-len(tt.wantRevoked), streams.Connected().Websocket, "out of the list when it returns")

			for name, conn := range conns {
				revoked := false

				for _, want := range tt.wantRevoked {
					revoked = revoked || want == name
				}

				select {
				case <-conn.closed:
					assert.True(t, revoked, "%s was closed but is still valid", name)
				case <-time.After(waitForClose(revoked)):
					assert.False(t, revoked, "%s is revoked and was not closed", name)
				}
			}
		})
	}
}

// waitForClose is how long a test waits for a close: long for a connection that must be closed, short for one that must
// not (the answer is already settled by the revalidation).
func waitForClose(revoked bool) time.Duration {
	if revoked {
		return keyedBound
	}

	return 20 * time.Millisecond
}

// The swap does not wait for a connection that is slow to close: Revalidate returns with the client out of the list
// while its close is held, and the close runs after.
func TestStreams_RevalidateDoesNotWaitForTheClose(t *testing.T) {
	t.Parallel()

	websockets := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
		Websocket: websockets, SSE: stream.NewSSEBroker(), Label: t.Name(),
	})

	conn := newCloseSignal()
	conn.hold = make(chan struct{})

	// registered after the streams: the held close ends before the streams are joined
	t.Cleanup(func() {
		select {
		case <-conn.hold:
		default:
			close(conn.hold)
		}

		require.NoError(t, streams.Close(context.Background()))
	})

	registerKeyed(t, websockets, conn, keyOld)

	done := make(chan struct{})

	go func() {
		streams.Revalidate(t.Context(), keyedRuntime(map[string]string{}))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(keyedBound):
		require.FailNow(t, "Revalidate waited for the close of a connection")
	}

	assert.Zero(t, streams.Connected().Websocket, "the revoked client is out of the list")

	select {
	case <-conn.closed:
		assert.Fail(t, "the close was held and did not run")
	default:
	}

	close(conn.hold)

	select {
	case <-conn.closed:
	case <-time.After(keyedBound):
		assert.Fail(t, "the close did not run once it was released")
	}
}

const (
	apiKeyHeader     = "X-Api-Key"
	ssePath          = "/stream/v1/sse/flag/change"
	wsPath           = "/stream/v1/ws/flag/change"
	bodyStreamCap    = `{"message":"Too many open streams, retry later"}` + "\n"
	bodyStreamUnauth = `{"message":"Unauthorized"}` + "\n"
)

// openStream connects to the SSE endpoint with the key in a header and returns the open response once the server sent
// its first bytes (the stream is registered then).
func openStream(t *testing.T, base string) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+ssePath, http.NoBody)
	require.NoError(t, err)
	req.Header.Set(apiKeyHeader, tenantKey)

	resp, err := testClient(t).Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, ": connected\n", line)

	return resp
}

// simultaneousStreams connects clients streams together and returns how many were served and how many refused with 503.
func simultaneousStreams(t *testing.T, base string, clients int) (int, int) {
	t.Helper()

	type answer struct {
		err    error
		status int
	}

	var (
		start   = make(chan struct{})
		answers = make(chan answer, clients)
		group   sync.WaitGroup
	)

	for range clients {
		group.Go(func() {
			<-start

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+ssePath, http.NoBody)
			if err != nil {
				answers <- answer{err: err}

				return
			}

			req.Header.Set(apiKeyHeader, tenantKey)

			resp, err := testclient.New(t).Do(req)
			if err != nil {
				answers <- answer{err: err}

				return
			}

			// the streams that were served stay open until the test ends: they hold the slots
			t.Cleanup(func() { _ = resp.Body.Close() })

			answers <- answer{status: resp.StatusCode}
		})
	}

	close(start)
	group.Wait()
	close(answers)

	var served, refused int

	for got := range answers {
		require.NoError(t, got.err)

		if got.status == http.StatusServiceUnavailable {
			refused++

			continue
		}

		served++
	}

	return served, refused
}

// A replica with a cap refuses the stream over it with 503 and a Retry-After, before the handler allocates anything;
// the refusal holds no slot, and a slot that a client gives back is taken by the next stream. N+1 clients that connect
// together get N streams.
func TestStreams_Limiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		path           string
		header         string
		key            string
		wantRetryAfter string
		wantBody       string
		wantStatus     int
		wantRefused    uint64
		max            int
		simultaneous   int
		wantServed     int
		wantRefusedNow int
	}{
		{
			name:           "SSE over the cap with the key in X-API-Key",
			path:           ssePath,
			header:         apiKeyHeader,
			key:            tenantKey,
			max:            1,
			wantStatus:     http.StatusServiceUnavailable,
			wantRetryAfter: "8",
			wantBody:       bodyStreamCap,
			wantRefused:    1,
		},
		{
			name: "SSE over the cap with the key as a bearer token", path: ssePath, header: authzHeader,
			max: 1, key: "Bearer " + tenantKey, wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8",
			wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name: "the WebSocket shares the cap", path: wsPath, header: apiKeyHeader, key: tenantKey, max: 1,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8", wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name:       "a bad key is refused with 401 and takes no slot",
			path:       ssePath,
			header:     apiKeyHeader,
			key:        "wrong-key-0001",
			max:        1,
			wantStatus: http.StatusUnauthorized,
			wantBody:   bodyStreamUnauth,
		},
		{
			name: "N+1 clients that connect together get N streams", max: 5, simultaneous: 6,
			wantServed: 5, wantRefusedNow: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{streamOpts: []stream.Option{
				stream.WithMaxStreams(tt.max), stream.WithReconnectWindow(time.Second, 15*time.Second),
				stream.WithJitter(func() float64 { return 0.5 }),
				// this test is about the cap of the replica: the shares of a key and of the callers without a key are off
				stream.WithMaxAnonymousStreams(0), stream.WithMaxStreamsPerKey(0),
			}})
			handler, _ := rig.chain(t)
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)

			if tt.simultaneous > 0 {
				served, refused := simultaneousStreams(t, server.URL, tt.simultaneous)
				assert.Equal(t, tt.wantServed, served)
				assert.Equal(t, tt.wantRefusedNow, refused)
				assert.Equal(t, tt.wantServed, rig.streams.Limiter().Open())

				return
			}

			first := openStream(t, server.URL)
			assert.Equal(t, 1, rig.streams.Limiter().Open())

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+tt.path, http.NoBody)
			require.NoError(t, err)
			req.Header.Set(tt.header, tt.key)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Equal(t, tt.wantRetryAfter, resp.Header.Get("Retry-After"))
			assert.Equal(t, tt.wantBody, string(body))
			assert.Equal(t, 1, rig.streams.Limiter().Open(), "a refusal holds nothing")
			assert.Equal(t, tt.wantRefused,
				rig.streams.Limiter().Stats().Refused[stream.TransportSSE][stream.ReasonCap]+
					rig.streams.Limiter().Stats().Refused[stream.TransportWebsocket][stream.ReasonCap])

			// the client leaves: its slot is free before the handler returned, and the next stream takes it
			require.NoError(t, first.Body.Close())
			assert.Eventually(t, func() bool { return rig.streams.Limiter().Open() == 0 }, waitBound, time.Millisecond)

			second := openStream(t, server.URL)
			assert.Equal(t, 1, rig.streams.Limiter().Open())
			require.NoError(t, second.Body.Close())
		})
	}
}

// The cost of a stream that is refused for the cap: the headers and the constant body, nothing else.
func BenchmarkStreamCapRefusal(b *testing.B) {
	rig := newV2With(b, &v2Options{streamOpts: []stream.Option{
		stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 15*time.Second),
		stream.WithJitter(func() float64 { return 0.5 }),
	}})
	handler, _ := rig.chain(b)

	slot, _, ok := rig.streams.Limiter().Acquire(b.Context(), stream.TransportSSE)
	require.True(b, ok)
	b.Cleanup(slot.Release)

	req, err := http.NewRequestWithContext(b.Context(), http.MethodGet, ssePath, http.NoBody)
	require.NoError(b, err)

	req.Header.Set(apiKeyHeader, tenantKey)

	sink := &sinkWriter{header: http.Header{}}

	b.ReportAllocs()

	for b.Loop() {
		sink.reset()
		handler.ServeHTTP(sink, req)

		if sink.status != http.StatusServiceUnavailable {
			require.Equal(b, http.StatusServiceUnavailable, sink.status)
		}
	}
}

// Both services are told the snapshot of the swap that the change comes from: it is the order that a stream keeps
// an older change from reaching a client after a newer one with.
func TestStreams_ServicesGetTheSnapshotOfTheChange(t *testing.T) {
	t.Parallel()

	socket, sse := newFakeWebsocket(t, false), newFakeSSE(t, false)
	streams := newStreams(t, "snapshot", socket, sse)
	t.Cleanup(func() { closeStreams(t, streams) })

	change := added("set", "flag", &flagdef.InternalFlag{})
	change.Snapshot = 42
	change.Config = &flagruntime.ConfigIdentity{ETag: "snapshot-etag"}
	streams.Broadcast(change)

	assert.EqualValues(t, 42, recv(t, socket.got, "the websocket delivery").snapshot)
	assert.EqualValues(t, 42, recv(t, sse.got, "the SSE delivery").snapshot)
}

const (
	relayMarker    = "marker-flag-set"
	relayMixedSet  = "mixed-flag-set"
	relayOnlySet   = "relay-only-flag-set"
	relaySecondKey = "second"
)

// A flag that changed only in a setting of the relay that no client reads (its span attributes) is not told to the
// streams, and a change that has such a flag next to one that did change tells only the latter.
func TestStreams_RelayOnlyChangeIsNotTold(t *testing.T) {
	t.Parallel()

	socket, sse := newFakeWebsocket(t, false), newFakeSSE(t, false)
	streams := newStreams(t, "relayonly", socket, sse)

	t.Cleanup(func() { closeStreams(t, streams) })

	before := &flagdef.InternalFlag{}
	spanned := &flagdef.InternalFlag{SpanAttributes: &spanattr.AttributeLists{RequestHeaders: []string{"x-a"}}}
	disabled := &flagdef.InternalFlag{Disable: new(true)}

	streams.Broadcast(flagruntime.Change{
		FlagSet: relayOnlySet, Diff: notifier.DiffCache{Updated: map[string]notifier.DiffUpdated{
			"k": {Before: before, After: spanned},
		}},
	})
	streams.Broadcast(flagruntime.Change{
		FlagSet: relayMixedSet, Diff: notifier.DiffCache{Updated: map[string]notifier.DiffUpdated{
			"k":            {Before: before, After: spanned},
			relaySecondKey: {Before: before, After: disabled},
		}},
	})
	streams.Broadcast(added(relayMarker, "m", before))

	collect := func(ch <-chan delivery) []delivery {
		var got []delivery

		for next := recv(t, ch, "a delivery"); next.name != relayMarker; next = recv(t, ch, "a delivery") {
			got = append(got, next)
		}

		return got
	}

	names := func(got []delivery) []string {
		out := make([]string, 0, len(got))
		for _, d := range got {
			out = append(out, d.name)
		}

		return out
	}

	assert.Equal(t, []string{relayMixedSet}, names(collect(sse.got)), "SSE: nothing for the change of the relay only")

	told := collect(socket.got)
	require.Equal(t, []string{relayMixedSet}, names(told), "websocket: nothing for the change of the relay only")
	left := slices.Collect(maps.Keys(told[0].diff.Updated))
	assert.Equal(t, []string{relaySecondKey}, left, "the flag of the relay only is left out")
}

type panicStreamState struct {
	wsCloserRan         chan struct{}
	sseDisconnectedCh   chan struct{}
	wsDisconnectedSet   string
	sseDisconnectedSet  string
	wsDeliveredFlagSet  []string
	sseDeliveredFlagSet []string
	wsAnonCalled        int
	sseAnonCalled       int
	sseRevokedCalled    int
	wsRevokedCalled     int
	mu                  sync.Mutex
	panicOnWSAnon       bool
	panicOnSSEAnon      bool
	panicOnSSERevoked   bool
	panicOnWSSend       bool
	panicOnSSESend      bool
}

type panicWSBroker struct {
	stream.WebsocketService

	state *panicStreamState
}

func (p *panicWSBroker) BroadcastChange(flagsetName string, _ uint64, _ notifier.DiffCache) {
	if p.state.panicOnWSSend && flagsetName == "a" {
		panic("send boom")
	}

	p.state.mu.Lock()
	p.state.wsDeliveredFlagSet = append(p.state.wsDeliveredFlagSet, flagsetName)
	p.state.mu.Unlock()
}

func (p *panicWSBroker) DisconnectAnonymous(string) {
	p.state.mu.Lock()
	p.state.wsAnonCalled++
	panicNow := p.state.panicOnWSAnon
	p.state.mu.Unlock()

	if panicNow {
		panic("ws anon boom")
	}
}

func (p *panicWSBroker) DisconnectRevoked(stream.KeyRoutes) []func() {
	p.state.mu.Lock()
	p.state.wsRevokedCalled++
	p.state.mu.Unlock()

	return nil
}

func (p *panicWSBroker) DisconnectFlagSet(flagSet string) []func() {
	p.state.mu.Lock()
	p.state.wsDisconnectedSet = flagSet
	p.state.mu.Unlock()

	ch := p.state.wsCloserRan

	return []func(){func() { close(ch) }}
}

func (*panicWSBroker) Close(context.Context) error    { return nil }
func (*panicWSBroker) WaitIdle(context.Context) error { return nil }

type panicSSEBroker struct {
	stream.SSEService

	state *panicStreamState
}

func (s *panicSSEBroker) BroadcastConfigChange(flagsetName string, _ stream.ConfigIdentity) error {
	if s.state.panicOnSSESend && flagsetName == "a" {
		panic("sse send boom")
	}

	s.state.mu.Lock()
	s.state.sseDeliveredFlagSet = append(s.state.sseDeliveredFlagSet, flagsetName)
	s.state.mu.Unlock()

	return nil
}

func (s *panicSSEBroker) DisconnectAnonymous(string) {
	s.state.mu.Lock()
	s.state.sseAnonCalled++
	panicNow := s.state.panicOnSSEAnon
	s.state.mu.Unlock()

	if panicNow {
		panic("sse anon boom")
	}
}

func (s *panicSSEBroker) DisconnectRevoked(stream.KeyRoutes) {
	s.state.mu.Lock()
	s.state.sseRevokedCalled++
	panicNow := s.state.panicOnSSERevoked
	s.state.mu.Unlock()

	if panicNow {
		panic("sse revoked boom")
	}
}

func (s *panicSSEBroker) DisconnectFlagSet(flagSet string) {
	s.state.mu.Lock()
	s.state.sseDisconnectedSet = flagSet
	s.state.mu.Unlock()
	close(s.state.sseDisconnectedCh)
}

func (*panicSSEBroker) Close(context.Context) error { return nil }

// Revalidate runs every broker disconnect call in isolation so a panic in one does not skip the others.
func TestStreams_Revalidate_IsolatesPanics(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		panicOnWSAnon     bool
		panicOnSSEAnon    bool
		panicOnSSERevoked bool
		wantWSAnon        int
		wantSSEAnon       int
		wantSSERevoked    int
		wantWSRevoked     int
	}{
		{
			name:           "websocket anonymous panic keeps running others",
			panicOnWSAnon:  true,
			wantWSAnon:     1,
			wantSSEAnon:    1,
			wantSSERevoked: 1,
			wantWSRevoked:  1,
		},
		{
			name:           "sse anonymous panic keeps running revoked",
			panicOnSSEAnon: true,
			wantWSAnon:     1,
			wantSSEAnon:    1,
			wantSSERevoked: 1,
			wantWSRevoked:  1,
		},
		{
			name:              "sse revoked panic keeps running websocket revoked",
			panicOnSSERevoked: true,
			wantWSAnon:        1,
			wantSSEAnon:       1,
			wantSSERevoked:    1,
			wantWSRevoked:     1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			state := &panicStreamState{
				panicOnWSAnon:     tt.panicOnWSAnon,
				panicOnSSEAnon:    tt.panicOnSSEAnon,
				panicOnSSERevoked: tt.panicOnSSERevoked,
			}
			streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
				Websocket: &panicWSBroker{state: state},
				SSE:       &panicSSEBroker{state: state},
				Label:     tt.name,
			})

			t.Cleanup(func() { closeStreams(t, streams) })

			streams.Revalidate(t.Context(), &flagruntime.Runtime{
				ByKey: map[string]*flagruntime.FlagSet{"k1": {Name: "a"}},
			})

			state.mu.Lock()
			assert.Equal(t, tt.wantWSAnon, state.wsAnonCalled)
			assert.Equal(t, tt.wantSSEAnon, state.sseAnonCalled)
			assert.Equal(t, tt.wantSSERevoked, state.sseRevokedCalled)
			assert.Equal(t, tt.wantWSRevoked, state.wsRevokedCalled)
			state.mu.Unlock()
		})
	}
}

// A lane send panic drops only that change, disconnects clients of the affected flag set, and keeps serving others.
func TestStreams_Broadcast_PanicDisconnectsFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		wantWSDisconnect  string
		wantSSEDisconnect string
		wantDelivered     string
		wantDropped       corehttp.DropCounts
		panicOnWSSend     bool
		panicOnSSESend    bool
	}{
		{
			name:             "websocket send panic",
			panicOnWSSend:    true,
			wantWSDisconnect: "a",
			wantDelivered:    "b",
			wantDropped:      corehttp.DropCounts{Websocket: 1},
		},
		{
			name:              "sse send panic",
			panicOnSSESend:    true,
			wantSSEDisconnect: "a",
			wantDelivered:     "b",
			wantDropped:       corehttp.DropCounts{SSE: 1},
		},
		{
			name:              "both lanes panic on send",
			panicOnWSSend:     true,
			panicOnSSESend:    true,
			wantWSDisconnect:  "a",
			wantSSEDisconnect: "a",
			wantDelivered:     "b",
			wantDropped:       corehttp.DropCounts{Websocket: 1, SSE: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			state := &panicStreamState{
				panicOnWSSend:     tt.panicOnWSSend,
				panicOnSSESend:    tt.panicOnSSESend,
				wsCloserRan:       make(chan struct{}),
				sseDisconnectedCh: make(chan struct{}),
			}
			streams := corehttp.NewStreamsWith(&corehttp.StreamsConfig{
				Websocket: &panicWSBroker{state: state},
				SSE:       &panicSSEBroker{state: state},
				Label:     tt.name,
			})

			t.Cleanup(func() { closeStreams(t, streams) })

			streams.Broadcast(added("a", "f1", &flagdef.InternalFlag{}))
			streams.Broadcast(added(tt.wantDelivered, "f2", &flagdef.InternalFlag{}))

			if tt.panicOnWSSend {
				recv(t, state.wsCloserRan, "websocket DisconnectFlagSet closer")
			}

			if tt.panicOnSSESend {
				recv(t, state.sseDisconnectedCh, "SSE DisconnectFlagSet")
			}

			require.Eventually(t, func() bool {
				state.mu.Lock()
				defer state.mu.Unlock()

				return slices.Contains(state.wsDeliveredFlagSet, tt.wantDelivered) &&
					slices.Contains(state.sseDeliveredFlagSet, tt.wantDelivered)
			}, 2*time.Second, 5*time.Millisecond)

			state.mu.Lock()
			assert.Equal(t, tt.wantWSDisconnect, state.wsDisconnectedSet)
			assert.Equal(t, tt.wantSSEDisconnect, state.sseDisconnectedSet)
			state.mu.Unlock()
			assert.Equal(t, tt.wantDropped, streams.Dropped())
		})
	}
}

// One key that holds its share of the streams is refused with the answer of its own limit, not the one of the cap of
// the replica, and the refusal counts under its own reason; the slot it gives back is taken by its next stream.
func TestStreams_PerKeyShare(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{streamOpts: []stream.Option{
		stream.WithMaxStreams(
			10,
		),
		stream.WithMaxStreamsPerKey(1),
		stream.WithReconnectWindow(time.Second, 15*time.Second),
		stream.WithJitter(func() float64 { return 0.5 }),
	}})
	handler, _ := rig.chain(t)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	first := openStream(t, server.URL)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+ssePath, http.NoBody)
	require.NoError(t, err)
	req.Header.Set(apiKeyHeader, tenantKey)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Equal(t, "8", resp.Header.Get("Retry-After"))
	assert.JSONEq(t, `{"message":"Too many open streams for this caller, retry later"}`, string(body))

	stats := rig.streams.Limiter().Stats()
	assert.Equal(t, uint64(1), stats.Refused[stream.TransportSSE][stream.ReasonKeyCap])
	assert.Zero(t, stats.Refused[stream.TransportSSE][stream.ReasonCap])
	assert.Equal(t, int64(1), stats.Keys)

	require.NoError(t, first.Body.Close())
	assert.Eventually(t, func() bool { return rig.streams.Limiter().Stats().Keys == 0 }, waitBound, time.Millisecond)

	second := openStream(t, server.URL)
	require.NoError(t, second.Body.Close())
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (s *refreshSource) RefreshFlagSet(ctx context.Context, _ string) (relaycore.RefreshResult, error) {
	return s.Refresh(ctx)
}
