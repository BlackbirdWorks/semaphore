package corehttp_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	spanPlain      = "plain"
	spanWeb        = "web"
	spanTenantAttr = "http.request.header.x-tenant-id"
	spanCore       = "core"
)

const spanTeamAttr = "flagEvaluation.metadata.team"

const spanFlagsYAML = `
tagged:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
  metadata: {team: core, owner: me, tries: 3, labels: {a: 1}}
  spanAttributes: {requestHeaders: [X-Client-Name], flagMetadata: [owner, labels]}
plain:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
  metadata: {team: core, owner: me}
`

const leakyFlag = `leaky:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
  spanAttributes: {requestHeaders: [Cookie]}
`

const spanBootstrap = `observability:
  tracing:
    spanAttributes:
      requestHeaders: [x-tenant-id, x-absent]
      flagMetadata: [team]
`

// spanRig is a relay with span attributes in the bootstrap and in a flag, whose spans are recorded in memory.
func spanRig(t *testing.T, extra string) (*v2, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	return newV2With(t, &v2Options{tracer: provider, flags: spanFlagsYAML, extra: extra}), sink
}

// spanOf returns the attributes of the ended span of the name whose tenant header attribute is the value (none: the
// only one of the name).
func spanOf(t *testing.T, sink *tracetest.SpanRecorder, name, tenant string) map[string]attribute.Value {
	t.Helper()

	var found map[string]attribute.Value

	for _, span := range sink.Ended() {
		if span.Name() != name {
			continue
		}

		attrs := map[string]attribute.Value{}
		for _, kv := range span.Attributes() {
			attrs[string(kv.Key)] = kv.Value
		}

		if tenant != "" &&
			!assert.ObjectsAreEqual([]string{tenant}, attrs[spanTenantAttr].AsStringSlice()) {
			continue
		}

		require.Nil(t, found, "one span of %s expected", name)

		found = attrs
	}

	require.NotNil(t, found, "no span %s of the tenant %q", name, tenant)

	return found
}

// chosen are the attributes that the operator chose: the ones that start with a chosen prefix.
func chosen(attrs map[string]attribute.Value) map[string]any {
	out := map[string]any{}

	for key, value := range attrs {
		if strings.HasPrefix(key, "http.request.header.") || strings.HasPrefix(key, "flagEvaluation.metadata.") {
			out[key] = value.AsInterface()
		}
	}

	return out
}

func headersOf(tenant string, more ...string) http.Header {
	headers := keyHeader(tenantKey)
	headers.Set("X-Tenant-Id", tenant)

	for i := 0; i+1 < len(more); i += 2 {
		headers.Add(more[i], more[i+1])
	}

	return headers
}

// The spans of the evaluations carry the headers and metadata keys of the bootstrap and of the flag, on every route
// that has a span; a credential header is never on a span.
func TestSpanAttributes_Routes(t *testing.T) {
	t.Parallel()

	rig, sink := spanRig(t, spanBootstrap)

	// a request that sends credentials and cookies as well
	creds := []string{"Cookie", "session=secret", "X-Client-Name", spanWeb}

	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"tagged", plainBody, headersOf("single", creds...))
	require.Equal(t, http.StatusOK, code)

	assert.Equal(t, map[string]any{
		spanTenantAttr:                      []string{"single"},
		"http.request.header.x-client-name": []string{spanWeb},
		spanTeamAttr:                        spanCore,
		"flagEvaluation.metadata.owner":     "me",
	}, chosen(spanOf(t, sink, "flagEvaluation", "single")))

	code, _, _ = do(t, http.MethodPost, rig.url+pathOFREPOne+spanPlain, plainBody, headersOf(spanPlain, creds...))
	require.Equal(t, http.StatusOK, code)

	assert.Equal(t, map[string]any{
		spanTenantAttr: []string{spanPlain},
		spanTeamAttr:   spanCore,
	}, chosen(spanOf(t, sink, "flagEvaluation", spanPlain)))

	code, _, _ = do(t, http.MethodPost, rig.url+"/v1/feature/tagged/eval",
		`{"evaluationContext":{"targetingKey":"u"},"defaultValue":false}`, headersOf("legacy", creds...))
	require.Equal(t, http.StatusOK, code)

	assert.Equal(t, map[string]any{
		spanTenantAttr:                      []string{"legacy"},
		"http.request.header.x-client-name": []string{spanWeb},
		spanTeamAttr:                        spanCore,
		"flagEvaluation.metadata.owner":     "me",
	}, chosen(spanOf(t, sink, "flagEvaluation", "legacy")))

	// the routes that answer many flags: the request headers of the bootstrap only
	code, first, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, plainBody, headersOf("bulk", creds...))
	require.Equal(t, http.StatusOK, code)

	want := map[string]any{spanTenantAttr: []string{"bulk"}}
	assert.Equal(t, want, chosen(spanOf(t, sink, spanAllFlags, "bulk")))

	// the short answer of a client that holds the tag has them too
	require.NotEmpty(t, first.Get("ETag"))

	headers := headersOf("revalidate", creds...)
	headers.Set("If-None-Match", first.Get("ETag"))

	code, _, _ = do(t, http.MethodPost, rig.url+pathOFREPBulk, plainBody, headers)
	require.Equal(t, http.StatusNotModified, code)

	want = map[string]any{spanTenantAttr: []string{"revalidate"}}
	assert.Equal(t, want, chosen(spanOf(t, sink, spanAllFlags, "revalidate")))

	code, _, _ = do(t, http.MethodPost, rig.url+pathAllFlags,
		allFlagsBody, headersOf("all", creds...))
	require.Equal(t, http.StatusOK, code)

	want = map[string]any{spanTenantAttr: []string{"all"}}
	assert.Equal(t, want, chosen(spanOf(t, sink, spanAllFlags, "all")))

	for _, span := range sink.Ended() {
		for _, kv := range span.Attributes() {
			key := strings.ToLower(string(kv.Key))
			assert.NotContains(t, key, "cookie")
			assert.NotContains(t, key, "authorization")
			assert.NotContains(t, key, "x-api-key")
		}
	}
}

// A flag that names a header that is refused is not valid: the flag file is refused as a whole, as for any flag that is
// not valid, and the relay keeps serving the last good version of the file, with the reason in /info.
func TestSpanAttributes_RefusedHeaderInAFlag(t *testing.T) {
	t.Parallel()

	rig, _ := spanRig(t, spanBootstrap)

	rig.flags[flagsObject] = []byte(spanFlagsYAML + leakyFlag)
	rig.refreshWithoutChange(t)

	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"leaky", plainBody, headersOf("x"))
	assert.Equal(t, http.StatusNotFound, code)

	code, _, _ = do(t, http.MethodPost, rig.url+pathOFREPOne+spanPlain, plainBody, headersOf("x"))
	assert.Equal(t, http.StatusOK, code)

	_, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)

	var info model.InfoResponse

	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config.FlagSources)
	require.Len(t, info.Config.FlagSources.Invalid, 1)
	assert.True(t, info.Config.FlagSources.Invalid[0].KeptPrevious)
	assert.Contains(t, info.Config.FlagSources.Invalid[0].Reason, "1 flags do not pass the flag check")
}

// Nothing configured: the spans have no attribute of these kinds, whatever the request sends.
func TestSpanAttributes_NothingConfigured(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	flags := strings.Replace(
		spanFlagsYAML,
		"  spanAttributes: {requestHeaders: [X-Client-Name], flagMetadata: [owner, labels]}\n",
		"",
		1,
	)
	rig := newV2With(t, &v2Options{tracer: provider, flags: flags})

	headers := headersOf("none", "X-Client-Name", spanWeb)

	for _, call := range []struct{ path, body string }{
		{pathOFREPOne + "tagged", plainBody}, {pathOFREPBulk, plainBody}, {pathAllFlags, allFlagsBody},
	} {
		code, _, _ := do(t, http.MethodPost, rig.url+call.path, call.body, headers)
		require.Equal(t, http.StatusOK, code)
	}

	for _, span := range sink.Ended() {
		for _, kv := range span.Attributes() {
			assert.NotContains(t, string(kv.Key), "http.request.header.")
			assert.NotContains(t, string(kv.Key), "flagEvaluation.metadata.")
		}
	}
}

// The span attributes of a flag are a setting of the relay: the flag configuration and the flag change do not carry
// them, a change of only them leaves the ETag and the hashes of the clients as they were, and the next evaluation span
// has the new attribute.
func TestSpanAttributes_ReloadOfOnlyTheList(t *testing.T) {
	t.Parallel()

	rig, sink := spanRig(t, spanBootstrap)

	configBody := `{"flags":["tagged"]}`

	first, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configBody, tenantKey, "")
	require.Equal(t, http.StatusOK, first.status)
	assert.NotContains(t, first.body, "spanAttributes", "the list is not in the flag configuration")
	assert.NotContains(t, first.body, "X-Client-Name")

	change, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, "")
	require.Equal(t, http.StatusOK, change.status)
	assert.NotContains(t, change.body, "spanAttributes")

	// only the list of the flag changes
	rig.flags[flagsObject] = []byte(strings.Replace(
		spanFlagsYAML, "requestHeaders: [X-Client-Name]", "requestHeaders: [X-Client-Name, X-Experiment]", 1))
	rig.publish(t)
	rig.poll(t)

	again, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configBody, tenantKey, first.tag)
	assert.Equal(t, http.StatusNotModified, again.status, "the ETag of the clients is the same")

	changed, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, "")
	assert.Equal(t, change.body, changed.body, "the flag change hashes are the same")

	code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"tagged", plainBody,
		headersOf("later", "X-Experiment", "blue", spanClientHeader, spanWeb))
	require.Equal(t, http.StatusOK, code)

	attrs := chosen(spanOf(t, sink, "flagEvaluation", "later"))
	assert.Equal(t, []string{"blue"}, attrs["http.request.header.x-experiment"], "the relay applied the new list")
	assert.Equal(t, []string{spanWeb}, attrs[spanClientAttr])
}

// The span attributes of a flag are read from the three formats of the flag files.
func TestSpanAttributes_FlagFileFormats(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		ext   string
		flags string
	}{
		{
			name: "json", ext: "json",
			flags: `{"tagged":{"variations":{"on":true,"off":false},"defaultRule":{"variation":"on"},` +
				`"spanAttributes":{"requestHeaders":["X-Client-Name"]}}}`,
		},
		{
			name: "toml", ext: "toml",
			flags: "[tagged.variations]\non = true\noff = false\n[tagged.defaultRule]\nvariation = \"on\"\n" +
				"[tagged.spanAttributes]\nrequestHeaders = [\"X-Client-Name\"]\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			rig := newV2With(t, &v2Options{tracer: provider, flags: tt.flags, flagsExt: tt.ext, extra: spanBootstrap})

			code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"tagged", plainBody,
				headersOf("fmt", spanClientHeader, spanWeb))
			require.Equal(t, http.StatusOK, code)

			assert.Equal(t, map[string]any{
				spanTenantAttr: []string{"fmt"},
				spanClientAttr: []string{spanWeb},
			}, chosen(spanOf(t, sink, "flagEvaluation", "fmt")))
		})
	}
}
