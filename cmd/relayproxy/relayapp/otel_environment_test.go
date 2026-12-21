package relayapp_test

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectorpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	envDisabled  = "OTEL_SDK_DISABLED"
	envEndpoint  = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envTracesURL = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	envMetricsEx = "OTEL_METRICS_EXPORTER"
	envTracesEx  = "OTEL_TRACES_EXPORTER"
	exporterNone = "none"
	exporterCons = "console"
	protobufType = "application/x-protobuf"
	tracesPath   = "/v1/traces"
	metricsPath  = "/v1/metrics"
)

// delivery is one request that the collector got.
type delivery struct {
	path        string
	contentType string
	body        []byte
}

// otlpVariables are the OpenTelemetry variables of the machine of the test: all are cleared, so that none leaks in.
func otlpVariables() []string {
	return []string{
		envDisabled, envEndpoint, envTracesURL,
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", envTracesEx, envMetricsEx, "OTEL_TRACES_SAMPLER",
		"OTEL_TRACES_SAMPLER_ARG", "OTEL_PROPAGATORS", "OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_EXPORTER_OTLP_PROTOCOL", "OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TIMEOUT",
		"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
	}
}

func resourceAttributes(res *resourcepb.Resource) map[string]string {
	out := map[string]string{}

	for _, attr := range res.GetAttributes() {
		out[attr.GetKey()] = attr.GetValue().GetStringValue()
	}

	return out
}

// The case of the owner of the relay: only the standard OTEL_* variables are set, with no observability key in the
// bootstrap file. A request to the relay produces a span that arrives at the collector as protobuf on /v1/traces, with
// the service name and the resource attributes of the variables, and the metrics arrive on /v1/metrics. The relay is
// started as the binary starts it, so that a line of the startup wiring that is lost fails this test.
func TestRun_OpenTelemetryFromTheStandardVariables(t *testing.T) {
	deliveries := make(chan delivery, 64)

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)

		deliveries <- delivery{path: r.URL.Path, contentType: r.Header.Get("Content-Type"), body: body}

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envEndpoint, collector.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=test,team=x")
	t.Setenv("OTEL_SERVICE_NAME", "my-relay")

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	// the stop flushes the batch of spans and the metrics: no timer is waited for
	rig.cancel()

	select {
	case code := <-rig.done:
		assert.Equal(t, 0, code)
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not stop")
	}

	var traces, metrics []delivery

	for len(deliveries) > 0 {
		got := <-deliveries

		switch got.path {
		case tracesPath:
			traces = append(traces, got)
		case metricsPath:
			metrics = append(metrics, got)
		}
	}

	wantAttrs := map[string]string{"service.name": "my-relay", "deployment.environment": "test", "team": "x"}

	require.NotEmpty(t, traces, "no span reached "+tracesPath)
	assert.Equal(t, protobufType, traces[0].contentType)

	var spans collectorpb.ExportTraceServiceRequest

	require.NoError(t, proto.Unmarshal(traces[0].body, &spans))
	require.NotEmpty(t, spans.GetResourceSpans())

	got := resourceAttributes(spans.GetResourceSpans()[0].GetResource())
	for key, want := range wantAttrs {
		assert.Equal(t, want, got[key], key)
	}

	assert.NotEmpty(t, spans.GetResourceSpans()[0].GetScopeSpans())

	require.NotEmpty(t, metrics, "no metric reached "+metricsPath)
	assert.Equal(t, protobufType, metrics[0].contentType)

	var points metricspb.ExportMetricsServiceRequest

	require.NoError(t, proto.Unmarshal(metrics[0].body, &points))
	require.NotEmpty(t, points.GetResourceMetrics())

	got = resourceAttributes(points.GetResourceMetrics()[0].GetResource())
	for key, want := range wantAttrs {
		assert.Equal(t, want, got[key], key)
	}

	// the start line says that OpenTelemetry is on, and where each value comes from
	logs := rig.stdout.String() + rig.stderr.String()
	assert.Contains(t, logs, `"msg":"OpenTelemetry"`)
	assert.Contains(t, logs, `"service_name":"my-relay"`)
	assert.Contains(t, logs, `"service_name_source":"environment"`)
	assert.NotContains(t, logs, collector.URL+tracesPath)
}

// text is the string of a JSON value, empty for a value that is left out.
func text(value any) string {
	//nolint:errcheck // optional type assertion; zero value fails assertion
	out, _ := value.(string)

	return out
}

// logLine is the line of the start that tells whether OpenTelemetry is on, from the log of the relay.
func logLine(t *testing.T, logs, msg string) map[string]any {
	t.Helper()

	for row := range strings.SplitSeq(logs, "\n") {
		var line map[string]any

		if json.Unmarshal([]byte(row), &line, jsonkit.Lenient()) == nil && line["msg"] == msg {
			return line
		}
	}

	require.FailNow(t, "no log line "+msg)

	return nil
}

// /info says what the start line says: the facts of OpenTelemetry are the same in both, whichever way it was switched
// on. The server of the routes and the server that starts are the same one, so the answer does not go stale.
func TestRun_OpenTelemetryInfoIsTheStartLine(t *testing.T) {
	tests := []struct {
		env        func(url string) map[string]string
		name       string
		wantTraces bool
		wantMetric bool
		wantOn     bool
	}{
		{name: "off", env: func(string) map[string]string { return nil }},
		{
			name:   "the general endpoint",
			env:    func(url string) map[string]string { return map[string]string{envEndpoint: url} },
			wantOn: true, wantTraces: true, wantMetric: true,
		},
		{
			name: "the endpoint of the traces alone",
			env: func(url string) map[string]string {
				return map[string]string{envTracesURL: url + tracesPath}
			},
			wantOn: true, wantTraces: true,
		},
		{
			name: "the endpoint of the metrics alone",
			env: func(url string) map[string]string {
				return map[string]string{"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": url + metricsPath}
			},
			wantOn: true, wantMetric: true,
		},
		{
			name: "the console exporter",
			env: func(string) map[string]string {
				return map[string]string{envTracesEx: exporterCons, envMetricsEx: "none"}
			},
			wantOn: true, wantTraces: true,
		},
		{
			name: envDisabled,
			env: func(url string) map[string]string {
				return map[string]string{envEndpoint: url, envDisabled: "true"}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				//nolint:errcheck // drains response body for connection reuse in test
				_, _ = io.Copy(io.Discard, r.Body)

				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(collector.Close)

			for _, name := range otlpVariables() {
				t.Setenv(name, "")
			}

			for name, value := range tt.env(collector.URL) {
				t.Setenv(name, value)
			}

			rig := startRelay(t, &rigOptions{})
			rig.awaitGeneration(1)

			status, body := get(t, rig.opsURL+"/info", nil)
			require.Equal(t, http.StatusOK, status)

			var info struct {
				OpenTelemetry map[string]any `json:"openTelemetry"`
			}

			require.NoError(t, json.Unmarshal([]byte(body), &info, jsonkit.Lenient()))
			require.NotNil(t, info.OpenTelemetry)

			line := logLine(t, rig.stdout.String()+rig.stderr.String(), "OpenTelemetry")

			assert.Equal(t, tt.wantOn, info.OpenTelemetry["enabled"])
			assert.Equal(t, line["enabled"], info.OpenTelemetry["enabled"])
			assert.Equal(t, line["reason"], info.OpenTelemetry["reason"])
			assert.Equal(t, line["service_name"], info.OpenTelemetry["serviceName"])

			for signal, want := range map[string]bool{"traces": tt.wantTraces, "metrics": tt.wantMetric} {
				got, present := info.OpenTelemetry[signal].(map[string]any)
				assert.Equal(t, want, present, signal)
				assert.Equal(t, want, line[signal+".exporter"] != nil, signal)

				if !want {
					continue
				}

				for _, key := range []string{"exporter", "protocol", "endpoint", "source", "sampler"} {
					assert.Equal(t, text(line[signal+"."+key]), text(got[key]), signal+"."+key)
				}
			}
		})
	}
}

// A collector that accepts and never answers does not keep the relay from stopping: OpenTelemetry has its own short
// bound, gives up with one warning, and the shutdown of the relay is the normal one.
func TestRun_OpenTelemetryHungCollectorDoesNotBlockTheStop(t *testing.T) {
	release := make(chan struct{})

	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, r.Body)

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(collector.Close)
	t.Cleanup(func() { close(release) })

	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envEndpoint, collector.URL)

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate(tenantKey)
	require.Equal(t, http.StatusOK, status)

	rig.cancel()

	select {
	case code := <-rig.done:
		assert.Equal(t, 0, code)
	case <-time.After(waitBound):
		require.FailNow(t, "a collector that does not answer kept the relay from stopping")
	}

	logs := rig.stdout.String() + rig.stderr.String()
	assert.Equal(t, 1, strings.Count(logs, "OpenTelemetry did not stop in time"))
	assert.NotContains(t, logs, "error stopping relay proxy")

	// OpenTelemetry stops last: the core had its stop, whole, before the collector was waited for
	assert.NotContains(t, logs, "shutdown: core did not stop cleanly")
	assert.Less(t, strings.Index(logs, logCore), strings.Index(logs, "OpenTelemetry did not stop in time"))
}

// The spans that the core ends while it stops are exported: OpenTelemetry stops after the core. The span is made in the
// polling loop when it is told to stop, which is the first thing the stop of the core does.
func TestRun_OpenTelemetryStopsAfterTheCore(t *testing.T) {
	const probe = "core.stop.probe"

	deliveries := make(chan delivery, 64)

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)

		deliveries <- delivery{path: r.URL.Path, contentType: r.Header.Get("Content-Type"), body: body}

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envEndpoint, collector.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv(envMetricsEx, "none")

	// the relay installs its tracer provider as the process-wide one: the probe is a span of the relay's provider
	rig := startRelay(t, &rigOptions{onCoreStop: func() {
		_, span := otel.Tracer("test").Start(context.Background(), probe)
		span.End()
	}})
	rig.awaitGeneration(1)

	// The probe is made when the polling loop is told to stop while it waits for its next round. A loop that is still
	// in its first round when the relay is cancelled leaves by the other path and never makes it: wait until the
	// loop is waiting.
	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	rig.cancel()

	select {
	case code := <-rig.done:
		assert.Equal(t, 0, code)
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not stop")
	}

	var names []string

	for len(deliveries) > 0 {
		got := <-deliveries
		if got.path != tracesPath {
			continue
		}

		var request collectorpb.ExportTraceServiceRequest

		require.NoError(t, proto.Unmarshal(got.body, &request))

		for _, resource := range request.GetResourceSpans() {
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					names = append(names, span.GetName())
				}
			}
		}
	}

	assert.Contains(t, names, probe)
}

// Export is asynchronous and never blocks a request: with a collector that accepts and never answers, a burst of
// requests that is larger than the queue of the batch processor completes while the one export is still held by the
// collector. The queue is small, so spans are dropped; the exports stay one at a time.
func TestRun_OpenTelemetryNeverBlocksTheRequests(t *testing.T) {
	const burst = 200

	var inFlight, maxInFlight atomic.Int32

	arrived := make(chan struct{}, burst)
	release := make(chan struct{})

	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		now := inFlight.Add(1)
		defer inFlight.Add(-1)

		for {
			seen := maxInFlight.Load()
			if now <= seen || maxInFlight.CompareAndSwap(seen, now) {
				break
			}
		}

		//nolint:errcheck // drains response body for connection reuse in test
		_, _ = io.Copy(io.Discard, r.Body)

		select {
		case arrived <- struct{}{}:
		default:
		}

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(collector.Close)
	t.Cleanup(func() { close(release) })

	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envEndpoint, collector.URL)
	t.Setenv(envMetricsEx, "none")
	t.Setenv("OTEL_BSP_MAX_QUEUE_SIZE", "16")
	t.Setenv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "8")

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	for range burst {
		status, _ := rig.evaluate(tenantKey)
		require.Equal(t, http.StatusOK, status)
	}

	// the export is held by the collector, and the whole burst has been answered all the same
	select {
	case <-arrived:
	case <-time.After(waitBound):
		require.FailNow(t, "no export reached the collector")
	}

	assert.Equal(t, int32(1), inFlight.Load(), "one export at a time")
	assert.Equal(t, int32(1), maxInFlight.Load(), "one export at a time")
}

// A start of OpenTelemetry that fails is logged once: the server does not try again what the startup wiring tried.
func TestRun_OpenTelemetryInitFailureIsLoggedOnce(t *testing.T) {
	for _, name := range otlpVariables() {
		t.Setenv(name, "")
	}

	t.Setenv(envEndpoint, "http://127.0.0.1:1")
	t.Setenv(envTracesEx, "no-such-exporter")

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	rig.cancel()

	select {
	case code := <-rig.done:
		assert.Equal(t, 0, code)
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not stop")
	}

	logs := rig.stdout.String() + rig.stderr.String()
	assert.Equal(t, 1, strings.Count(logs, "error while initializing OTel, continuing without tracing enabled"))
}
