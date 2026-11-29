package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	ofrephandler "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

const benchBulkBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

// bulkRoute is the bulk evaluation of a flag set of many flags through the handler and the ETag middleware, on the core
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
	route := bulkRoute{handler: middleware.ETag()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := ctrl.BulkEvaluate(w, r); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}))}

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

// BenchmarkBulkEvaluate measures a bulk OFREP evaluation of a flag set of 10, 100 and 1000 flags through the handler and
// the ETag middleware, on the core of the relay: for the whole flag set, and for a request that carries the tag of the
// answer in If-None-Match (the 304 of a client that revalidates). It guards the bulk hot path: allocations per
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
				b.ReportAllocs()

				for b.Loop() {
					rec := httptest.NewRecorder()
					route.handler.ServeHTTP(rec, route.request(b, tt.ifNoneMatch))

					if rec.Code != tt.want {
						require.Equal(b, tt.want, rec.Code)
					}
				}
			})
		}
	}
}

// sinkBulkStatus keeps the status of the last answer that the allocation test measured.
var sinkBulkStatus int

// A bulk request that carries the tag of its answer costs no allocation per flag: the allocations of the 304 are the
// same for 10 and for 100 flags, and a fraction of what the evaluation of the 100 flags allocates, which is the control
// row (it must allocate, at least once per flag). It is not parallel on purpose: AllocsPerRun counts the allocations of
// the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestBulkEvaluate_Allocations(t *testing.T) {
	small := newBulkRoute(t, 10)
	large := newBulkRoute(t, 100)

	measure := func(route bulkRoute, ifNoneMatch string) float64 {
		return testing.AllocsPerRun(50, func() {
			rec := httptest.NewRecorder()
			route.handler.ServeHTTP(rec, route.request(t, ifNoneMatch))
			sinkBulkStatus = rec.Code
		})
	}

	notModifiedSmall := measure(small, small.tag)
	assert.Equal(t, http.StatusNotModified, sinkBulkStatus, "10 flags, tag")

	notModifiedLarge := measure(large, large.tag)
	assert.Equal(t, http.StatusNotModified, sinkBulkStatus, "100 flags, tag")

	evaluated := measure(large, "")
	assert.Equal(t, http.StatusOK, sinkBulkStatus, "100 flags, no tag")

	// the race detector adds an allocation or two to a run, whatever the flags
	assert.InDelta(t, notModifiedSmall, notModifiedLarge, 3, "the 304 does not allocate per flag")
	assert.GreaterOrEqual(t, evaluated, float64(100), "the control: the evaluation of 100 flags allocates")
	assert.Less(t, notModifiedLarge*3, evaluated, "the 304 allocates a fraction of the evaluation")
	t.Logf("304 of 10 flags %v allocs, 304 of 100 flags %v allocs, 200 of 100 flags %v allocs",
		notModifiedSmall, notModifiedLarge, evaluated)
}
