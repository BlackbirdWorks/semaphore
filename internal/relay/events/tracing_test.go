//go:build !docker

package events_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/azureexporter"
	"github.com/blackbirdworks/semaphore/exporter/kinesisexporter"
	"github.com/blackbirdworks/semaphore/exporter/redshiftexporter"
	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	spanFlush   = "exporter flush"
	spanSQSSend = "SQS.SendMessageBatch"
	tracedQueue = "queue"
	tracedKeyID = "AKIDEXAMPLEKEY"
	// tracedRegion is the region of every AWS connection of these tests.
	tracedRegion = "us-east-1"
	// tracedAzureKey() is base64, as the key of a storage account is.
	connTraced    = "traced"
	exporterTrace = "traced-exporter"
)

// foundSpans are the last flush span and the last SQS send span a sink ended; a field is nil when none ended.
type foundSpans struct {
	flush sdktrace.ReadOnlySpan
	send  sdktrace.ReadOnlySpan
}

func tracedProviders(t *testing.T) (tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return tracing.New(provider, nil, nil), sink
}

// sqsSpecs is an SQS exporter on a connection that points to the endpoint, with static credentials.
func sqsSpecs(endpoint string) (events.Specs, map[string]connection.Spec) {
	specs := events.Specs{
		Connections: map[string]bootstrap.Connection{connTraced: {SQS: &bootstrap.SQSConnection{
			Type: bootstrap.TypeSQS, QueueURL: endpoint + "/" + tracedQueue,
		}}},
		Exporters: map[string]bootstrap.Exporter{
			exporterTrace: {Kind: bootstrap.ExporterSQS, Connection: connTraced},
		},
	}

	return specs, map[string]connection.Spec{connTraced: &connection.AWSSpec{
		Type:     connection.KindSQS,
		Endpoint: endpoint, Region: tracedRegion,
		Credentials: connection.Credentials{
			Type:            connection.CredentialsStatic,
			AccessKeyID:     secret.New(tracedKeyID),
			SecretAccessKey: secret.New(tracedSecret()),
		},
	}}
}

func TestExporterFlushSpan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		status     int
		traced     bool
		wantStatus codes.Code
		wantSend   codes.Code
	}{
		{name: "ok", status: http.StatusOK, traced: true, wantStatus: codes.Unset, wantSend: codes.Ok},
		{
			name:       "a failed flush",
			status:     http.StatusBadRequest,
			traced:     true,
			wantStatus: codes.Error,
			wantSend:   codes.Error,
		},
		{name: "tracing off", status: http.StatusOK, traced: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				w.WriteHeader(tt.status)

				if tt.status == http.StatusOK {
					// the client checks the digest of the body it sent
					var sent struct{ MessageBody string }

					//nolint:errcheck // best-effort read/decode in test handler or fake
					_ = json.UnmarshalRead(r.Body, &sent, jsonkit.Lenient())
					sum := md5.Sum([]byte(sent.MessageBody))

					//nolint:errcheck // best-effort write in test handler or fake
					_, _ = w.Write([]byte(`{"MessageId":"m","MD5OfMessageBody":"` + hex.EncodeToString(sum[:]) + `"}`))
				} else {
					//nolint:errcheck // best-effort write in test handler or fake
					_, _ = w.Write([]byte(`{"__type":"InvalidParameterValue","message":"bad"}`))
				}
			}))
			t.Cleanup(server.Close)

			providers, sink := tracedProviders(t)
			if !tt.traced {
				providers = tracing.Providers{}
			}

			specs, conns := sqsSpecs(server.URL)
			fac := connection.New(connection.WithTracing(providers))
			require.NoError(t, fac.Replace(conns))

			built, err := events.Builder{Factory: fac}.Exporters(t.Context(), specs)
			require.NoError(t, err)
			require.Len(t, built, 1)

			exp := built[0].Config.Exporter

			// the flush runs in the context of a request that kept it (as a goroutine that captured one would): it is
			// still a root of its own
			ctx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
			err = exp.Export(logctx.With(ctx, slog.New(slog.DiscardHandler)), []exporter.ExportableEvent{ev(1)})

			request.End()

			if tt.wantStatus == codes.Error {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			if !tt.traced {
				assert.Empty(t, sink.Ended(), "tracing off records nothing")

				return
			}

			found := findSpans(sink)
			flush, send := found.flush, found.send
			require.NotNil(t, flush, "the flush has a span")
			require.NotNil(t, send, "the SQS call has a span")

			assert.Equal(t, trace.SpanKindInternal, flush.SpanKind())
			assert.False(t, flush.Parent().IsValid(), "a flush is a root, not a child of a request")
			assert.NotEqual(t, request.SpanContext().TraceID(), flush.SpanContext().TraceID())
			assert.Empty(t, flush.Links(), "a flush of a batch links to no request")
			assert.Equal(t, trace.SpanKindClient, send.SpanKind())
			assert.Equal(t, flush.SpanContext().SpanID(), send.Parent().SpanID(), "the call is a child of the flush")
			assert.Equal(t, tt.wantStatus, flush.Status().Code)
			assert.Equal(t, tt.wantSend, send.Status().Code)

			attrs := map[string]string{}
			for _, kv := range flush.Attributes() {
				attrs[string(kv.Key)] = kv.Value.String()
			}

			assert.Equal(t, map[string]string{
				"semaphore.exporter.name": exporterTrace, "semaphore.exporter.kind": bootstrap.ExporterSQS,
				"semaphore.exporter.events": "1",
				tracing.AttrWork:            tracing.WorkBackground, tracing.AttrComponent: tracing.ComponentExporter,
			}, attrs)
			assertNoSecretInSpans(t, sink, tracedSecret(), tracedKeyID)
		})
	}
}

func findSpans(sink *tracetest.SpanRecorder) foundSpans {
	var found foundSpans

	for _, span := range sink.Ended() {
		switch span.Name() {
		case spanFlush:
			found.flush = span
		case spanSQSSend:
			found.send = span
		}
	}

	return found
}

func assertNoSecretInSpans(t *testing.T, sink *tracetest.SpanRecorder, secrets ...string) {
	t.Helper()

	for _, span := range sink.Ended() {
		texts := []string{span.Name(), span.Status().Description}

		for _, kv := range span.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}

		for _, ev := range span.Events() {
			texts = append(texts, ev.Name)

			for _, kv := range ev.Attributes {
				texts = append(texts, kv.Value.String())
			}
		}

		for _, hidden := range secrets {
			assert.NotContains(t, strings.Join(texts, "\n"), hidden, "span %s", span.Name())
		}
	}
}

// The exporters that build their client from the configuration of a connection get the tracer provider of the relay as
// an option of the client, and no option when tracing is off.
func TestBuilderClientOptions(t *testing.T) {
	t.Parallel()

	kinds := []struct {
		conn  bootstrap.Connection
		spec  connection.Spec
		count func(testing.TB, *events.ExporterDef) int
		name  string
		exp   bootstrap.Exporter
	}{
		{
			name: "sqs", exp: bootstrap.Exporter{Kind: bootstrap.ExporterSQS, Connection: connTraced},
			conn: bootstrap.Connection{SQS: &bootstrap.SQSConnection{Type: bootstrap.TypeSQS, QueueURL: "http://q/q"}},
			spec: &connection.AWSSpec{Type: connection.KindSQS, Region: tracedRegion},
			count: func(tb testing.TB, d *events.ExporterDef) int {
				tb.Helper()

				return len(inner[*sqsexporter.Exporter](tb, d).SQSClientOptions)
			},
		},
		{
			name: "kinesis",
			exp:  bootstrap.Exporter{Kind: bootstrap.ExporterKinesis, Connection: connTraced, StreamName: "s"},
			conn: bootstrap.Connection{Kinesis: &bootstrap.KinesisConnection{Type: bootstrap.TypeKinesis}},
			spec: &connection.AWSSpec{Type: connection.KindKinesis, Region: tracedRegion},
			count: func(tb testing.TB, d *events.ExporterDef) int {
				tb.Helper()

				return len(inner[*kinesisexporter.Exporter](tb, d).KinesisOptions)
			},
		},
		{
			name: "redshift", exp: bootstrap.Exporter{
				Kind: bootstrap.ExporterRedshift, Connection: connTraced, Database: "d", ClusterIdentifier: "c",
			},
			conn: bootstrap.Connection{Redshift: &bootstrap.RedshiftConnection{Type: bootstrap.TypeRedshift}},
			spec: &connection.AWSSpec{Type: connection.KindRedshift, Region: tracedRegion},
			count: func(tb testing.TB, d *events.ExporterDef) int {
				tb.Helper()

				return len(inner[*redshiftexporter.Exporter](tb, d).RedshiftOptions)
			},
		},
	}

	for _, tt := range kinds {
		for _, traced := range []bool{true, false} {
			t.Run(tt.name+map[bool]string{true: " traced", false: " untraced"}[traced], func(t *testing.T) {
				t.Parallel()

				providers, _ := tracedProviders(t)
				if !traced {
					providers = tracing.Providers{}
				}

				fac := connection.New(connection.WithTracing(providers))
				require.NoError(t, fac.Replace(map[string]connection.Spec{connTraced: tt.spec}))

				specs := events.Specs{
					Connections: map[string]bootstrap.Connection{connTraced: tt.conn},
					Exporters:   map[string]bootstrap.Exporter{exporterTrace: tt.exp},
				}

				built, err := events.Builder{Factory: fac}.Exporters(t.Context(), specs)
				require.NoError(t, err)
				require.Len(t, built, 1)

				want := 0
				if traced {
					want = 1
				}

				assert.Equal(t, want, tt.count(t, &built[0]))
			})
		}
	}
}

// The Azure exporter sends its requests through the instrumented transport: each upload is a client span below the
// flush, with the trace context on the request, and the key of the account is in no span.
func TestExporterFlushSpan_Azure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		status     int
		wantStatus codes.Code
	}{
		{name: "ok", status: http.StatusCreated, wantStatus: codes.Unset},
		{name: "a refused upload", status: http.StatusForbidden, wantStatus: codes.Error},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			withKey := buildEnv()
			withKey["KEY"] = tracedAzureKey()

			var (
				mu     sync.Mutex
				parent []string
			)

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()

				parent = append(parent, r.Header.Get("Traceparent"))
				mu.Unlock()

				w.WriteHeader(tt.status)
			}))
			t.Cleanup(server.Close)

			providers, sink := tracedProviders(t)
			fac := connection.New(connection.WithTracing(providers))
			cfg, opts := parseDoc(
				t,
				connections+"exporters:\n  e: {kind: azureBlobStorage, container: c, accountName: acct,\n"+
					"        accountKey: {fromEnv: KEY}}\n",
				withKey,
			)

			built, err := events.Builder{Factory: fac, Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			inner[*azureexporter.Exporter](t, &built[0]).ServiceURL = server.URL + "/acct"

			exp := built[0].Config.Exporter

			// the flush runs in the context of a request that kept it (as a goroutine that captured one would): it is
			// still a root of its own
			ctx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
			err = exp.Export(logctx.With(ctx, slog.New(slog.DiscardHandler)), []exporter.ExportableEvent{ev(1)})

			request.End()

			if tt.wantStatus == codes.Error {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			flush := findSpans(sink).flush
			require.NotNil(t, flush)
			assert.Equal(t, tt.wantStatus, flush.Status().Code)

			var clients int

			for _, span := range sink.Ended() {
				if span.SpanKind() != trace.SpanKindClient {
					continue
				}

				clients++

				assert.Equal(t, flush.SpanContext().SpanID(), span.Parent().SpanID(), "a child of the flush")
			}

			assert.Positive(t, clients, "the upload has a client span")

			mu.Lock()
			defer mu.Unlock()

			require.NotEmpty(t, parent)
			assert.Contains(t, parent[0], flush.SpanContext().TraceID().String())
			assertNoSecretInSpans(t, sink, tracedAzureKey())
		})
	}
}

// The Azure client has no timeout of its own: an upload is bounded by the context of the flush only, so a large body on
// a slow link is not cut by a whole-request limit.
func TestBuilder_AzureClientHasNoTimeout(t *testing.T) {
	t.Parallel()

	withKey := buildEnv()
	withKey["KEY"] = tracedAzureKey()

	providers, _ := tracedProviders(t)
	fac := connection.New(connection.WithTracing(providers))
	cfg, opts := parseDoc(
		t,
		connections+"exporters:\n  e: {kind: azureBlobStorage, container: c, accountName: acct,\n"+
			"        accountKey: {fromEnv: KEY}}\n",
		withKey,
	)

	built, err := events.Builder{Factory: fac, Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)

	azure := inner[*azureexporter.Exporter](t, &built[0])
	require.NotNil(t, azure.ClientOptions)

	client, ok := azure.ClientOptions.Transport.(*http.Client)
	require.True(t, ok, "the transport is an HTTP client")
	assert.Zero(t, client.Timeout)
	assert.NotNil(t, client.CheckRedirect)
}

// The log line of a flush has the component of the exporter and the IDs of the span of the flush, once each, and a
// flush that is cut because the relay stops is not an error.
func TestExporterFlush_LogLineAndCancel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
	}{
		{name: "a flush that fails and is dropped logs with the IDs"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				w.WriteHeader(http.StatusBadRequest)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(`{"__type":"InvalidParameterValue","message":"bad"}`))
			}))
			t.Cleanup(server.Close)

			providers, sink := tracedProviders(t)
			specs, conns := sqsSpecs(server.URL)

			fac := connection.New(connection.WithTracing(providers))
			require.NoError(t, fac.Replace(conns))

			built, err := events.Builder{Factory: fac}.Exporters(t.Context(), specs)
			require.NoError(t, err)
			require.Len(t, built, 1)

			built[0].Pipeline = events.Pipeline{Retry: events.RetryPolicy{Drop: true, MaxAttempts: 1}}

			var logged bytes.Buffer

			service, err := slogkit.New("json", "debug", slogkit.WithWriter(&logged))
			require.NoError(t, err)

			disp := newDispatcher(t, &events.DispatcherConfig{Logger: service.Slog})
			require.NoError(t, disp.Start(t.Context()))

			_, err = disp.Apply(t.Context(), built)
			require.NoError(t, err)
			require.True(t, disp.Collect(ev(1)))

			//nolint:errcheck // best-effort cleanup in test teardown
			_, _ = disp.Shutdown(bounded(t))

			flush := findSpans(sink).flush
			require.NotNil(t, flush)

			line := logged.String()
			assert.Contains(t, line, `"component":"exporter"`)
			assert.Contains(t, line, `"trace_id":"`+flush.SpanContext().TraceID().String()+`"`)
			assert.Contains(t, line, `"span_id":"`+flush.SpanContext().SpanID().String()+`"`)
		})
	}
}

// A flush that is cut because the relay stops (its context is cancelled) is not an error; one that ran past its
// deadline is, also when the context that the exporter gets is cancelled with the deadline as its cause.
func TestExporterFlush_CutStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cause      error
		name       string
		wantStatus codes.Code
	}{
		{name: "the relay stops", cause: context.Canceled, wantStatus: codes.Unset},
		{name: "the flush deadline passed", cause: fmt.Errorf("flush deadline: %w", context.DeadlineExceeded),
			wantStatus: codes.Error},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			providers, sink := tracedProviders(t)
			specs, conns := sqsSpecs(server.URL)

			fac := connection.New(connection.WithTracing(providers))
			require.NoError(t, fac.Replace(conns))

			built, err := events.Builder{Factory: fac}.Exporters(t.Context(), specs)
			require.NoError(t, err)
			require.Len(t, built, 1)

			ctx, cancel := context.WithCancelCause(logctx.With(t.Context(), slog.New(slog.DiscardHandler)))
			cancel(tt.cause)

			require.Error(t, built[0].Config.Exporter.Export(ctx, []exporter.ExportableEvent{ev(1)}))

			flush := findSpans(sink).flush
			require.NotNil(t, flush)
			assert.Equal(t, tt.wantStatus, flush.Status().Code)
		})
	}
}

func tracedSecret() string {
	return testsecret.Decode("d0phbHJYVXRuRkVNSS1zZWNyZXQta2V5")
}

func tracedAzureKey() string {
	return testsecret.Decode("YzJWamNtVjBMV0Y2ZFhKbExXRmpZMjkxYm5RdGEyVjU=")
}
