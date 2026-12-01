package relayapp_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

const (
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
		"OTEL_SDK_DISABLED", "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "OTEL_TRACES_EXPORTER", "OTEL_METRICS_EXPORTER", "OTEL_TRACES_SAMPLER",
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

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=test,team=x")
	t.Setenv("OTEL_SERVICE_NAME", "my-relay")

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	status, _ := get(t, rig.url+readyPath, nil)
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

	var spans tracepb.ExportTraceServiceRequest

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
