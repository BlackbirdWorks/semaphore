package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	ofrephandler "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

const benchBulkBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

// bulkRoute is the bulk evaluation of a flag set of many flags through the handler, on the core
// of the relay, without the HTTP server: what a request costs the relay.
type bulkRoute struct {
	handler http.Handler
	// tag is the ETag of the answer to benchBulkBody.
	tag string
}

func newBulkRoute(tb testing.TB, flags int) bulkRoute {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})
	ctrl := ofrephandler.NewOFREPEvaluate(corehttp.NewAdapter(rig.core), &metric.Metrics{}, ofrephandler.EventStream{})
	route := bulkRoute{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := ctrl.BulkEvaluate(w, r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	})}

	first := httptest.NewRecorder()
	route.handler.ServeHTTP(first, route.request(tb, ""))
	require.Equal(tb, http.StatusOK, first.Code)

	route.tag = first.Header().Get("ETag")
	require.NotEmpty(tb, route.tag)

	return route
}

func (bulkRoute) request(tb testing.TB, ifNoneMatch string) *http.Request {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags",
		strings.NewReader(benchBulkBody))
	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	return req
}

// BenchmarkBulkEvaluate measures a bulk OFREP evaluation of a flag set of 10, 100 and 1000 flags through the handler
// on the core of the relay: for the whole flag set, and for a request that carries the tag of
// the answer in If-None-Match (the 304 of a client that revalidates). It guards the bulk hot path: allocations per
// operation must not increase.
func BenchmarkBulkEvaluate(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		route := newBulkRoute(b, flags)

		for _, tt := range []struct {
			name        string
			ifNoneMatch string
			want        int
		}{
			{name: "all", ifNoneMatch: "", want: http.StatusOK},
			{name: "matching-etag", ifNoneMatch: route.tag, want: http.StatusNotModified},
		} {
			b.Run("flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
				lean := newLeanRequest(b, http.MethodPost, pathBulk, benchBulkBody, tt.ifNoneMatch)

				b.ReportAllocs()

				var status int

				for b.Loop() {
					status = lean.serve(route.handler)
				}

				require.Equal(b, tt.want, status)
			})
		}
	}
}
