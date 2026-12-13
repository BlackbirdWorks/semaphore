package relaycore_test

import (
	"net/http"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

// Deps.HTTPTransport is the transport under the http flag source and the webhook notifier: both are served from
// memory, and the tracing wrapper stays around it, so every request still carries the trace context.
func TestCore_HTTPTransport_KeepsTheTracing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := httpfake.New(httpfake.ETag)
		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("sets/one.yaml", []byte(setFileOne))

		network := memhttp.New()
		network.Handle("flags.test", fake)
		network.Handle("hook.test", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))

		opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: "https://hook.test/secret-path"})
		sink := newSpanSink(t)
		deps, harness := newBubbleDeps(t, opts)
		sink.tune(deps)
		deps.HTTPTransport = network

		doc := "version: 2\nconnections:\n  web:\n" + httpConn("https://flags.test", "") +
			flagTail(httpSources("web", "sets/one.yaml"), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)

		// the flag source sends the trace context; the webhook is a third party, that gets none (its span stays here)
		var traced, bare, clients int

		for _, req := range network.Requests() {
			if req.Header.Get("Traceparent") != "" {
				traced++
			} else {
				bare++
			}
		}

		for _, span := range sink.Ended() {
			if span.SpanKind() == trace.SpanKindClient {
				clients++
			}
		}

		assert.Equal(t, len(network.Requests()), clients, "every request has a client span")
		assert.Positive(t, traced, "the requests of the flag source carry traceparent")
		assert.Equal(t, 1, bare, "the webhook request carries none")
	})
}
