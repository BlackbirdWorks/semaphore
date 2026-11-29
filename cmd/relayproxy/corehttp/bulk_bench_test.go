package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	ofrephandler "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

const benchBulkBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

// BenchmarkBulkEvaluate measures a bulk OFREP evaluation of a flag set of 10, 100 and 1000 flags through the handler and
// the ETag middleware, on the core of the relay: for the whole flag set, and for a request that carries the tag of the
// answer in If-None-Match (the 304 of a client that revalidates). It guards the bulk hot path: allocations per
// operation must not increase.
func BenchmarkBulkEvaluate(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})
		ctrl := ofrephandler.NewOFREPEvaluate(corehttp.NewAdapter(rig.core), &metric.Metrics{}, ofrephandler.EventStream{})
		handler := middleware.ETag()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := ctrl.BulkEvaluate(w, r); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		}))

		request := func(tb testing.TB, ifNoneMatch string) *http.Request {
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

		first := httptest.NewRecorder()
		handler.ServeHTTP(first, request(b, ""))
		require.Equal(b, http.StatusOK, first.Code)

		tag := first.Header().Get("ETag")
		require.NotEmpty(b, tag)

		for _, tt := range []struct {
			name        string
			ifNoneMatch string
			want        int
		}{
			{name: "all", ifNoneMatch: "", want: http.StatusOK},
			{name: "matching-etag", ifNoneMatch: tag, want: http.StatusNotModified},
		} {
			b.Run("flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
				b.ReportAllocs()

				for b.Loop() {
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, request(b, tt.ifNoneMatch))

					if rec.Code != tt.want {
						require.Equal(b, tt.want, rec.Code)
					}
				}
			})
		}
	}
}
