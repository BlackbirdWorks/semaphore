package corehttp_test

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	allFlagsBody = `{"evaluationContext":{"key":"u"}}`
	spanAllFlags = "AllFlagsState"
)

// A route with a span attribute configured and a usage exporter does both: the span carries the header attribute and
// the usage records count the answers once.
func TestSpanAttributes_WithUsageCounting(t *testing.T) {
	t.Parallel()

	const (
		tagged = "tenant/tagged"
		plain  = "tenant/plain"
		tenant = "both"
	)

	bulk := func(t *testing.T, rig *usageRig, who, tag string) http.Header {
		t.Helper()

		headers := headersOf(who)
		if tag != "" {
			headers.Set("If-None-Match", tag)
		}

		status, header, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, plainBody, headers)
		require.Equal(t, map[bool]int{true: http.StatusNotModified, false: http.StatusOK}[tag != ""], status)

		return header
	}

	tests := []struct {
		run        func(t *testing.T, rig *usageRig)
		wantCounts map[string]int64
		name       string
		wantSpan   string
		wantTenant string
	}{
		{
			name: "ofrep single",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				code, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"tagged", plainBody, headersOf(tenant))
				require.Equal(t, http.StatusOK, code)
			},
			wantSpan:   "flagEvaluation",
			wantCounts: map[string]int64{tagged: 1},
		},
		{
			name: "legacy eval",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				code, _, _ := do(t, http.MethodPost, rig.url+fmt.Sprintf(pathEval, "tagged"),
					`{"evaluationContext":{"targetingKey":"u"},"defaultValue":false}`, headersOf(tenant))
				require.Equal(t, http.StatusOK, code)
			},
			wantSpan:   "flagEvaluation",
			wantCounts: map[string]int64{tagged: 1},
		},
		{
			name: "ofrep bulk 200",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				bulk(t, rig, tenant, "")
			},
			wantSpan:   spanAllFlags,
			wantCounts: map[string]int64{tagged: 1, plain: 1},
		},
		{
			name: "ofrep bulk 304",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				bulk(t, rig, "revalidate", bulk(t, rig, tenant, "").Get("ETag"))
			},
			wantSpan:   spanAllFlags,
			wantTenant: "revalidate",
			wantCounts: map[string]int64{tagged: 2, plain: 2},
		},
		{
			name: "legacy all flags",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				code, _, _ := do(t, http.MethodPost, rig.url+pathAllFlags,
					allFlagsBody, headersOf(tenant))
				require.Equal(t, http.StatusOK, code)
			},
			wantSpan:   spanAllFlags,
			wantCounts: map[string]int64{tagged: 1, plain: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			rig := newUsageRigWith(t, &v2Options{tracer: provider, flags: spanFlagsYAML, extra: spanBootstrap})

			tt.run(t, rig)

			want := cmp.Or(tt.wantTenant, tenant)
			attrs := spanOf(t, sink, tt.wantSpan, want)
			assert.Equal(t, []string{want}, attrs[spanTenantAttr].AsStringSlice())

			assert.Equal(t, tt.wantCounts, recordCounts(rig.endWindow(t, time.Minute, len(tt.wantCounts))))
		})
	}
}
