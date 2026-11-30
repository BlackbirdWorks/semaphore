package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

const (
	pathBulk      = "/ofrep/v1/evaluate/flags"
	etagBenchBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
)

// etagRoute is one endpoint that answers a conditional request, through the real routes of the relay (the
// authentication, the middleware, the handler) and without a socket.
type etagRoute struct {
	name   string
	method string
	path   string
	body   string
}

func etagRoutes() []etagRoute {
	return []etagRoute{
		{name: routeChange, method: http.MethodGet, path: pathChange},
		{name: "flag-configuration", method: http.MethodPost, path: pathConfig, body: `{}`},
		{name: "flag-configuration-list", method: http.MethodPost, path: pathConfig,
			body: `{"flags":["flag-1","flag-2","flag-3"]}`},
		{name: routeBulk, method: http.MethodPost, path: pathBulk, body: etagBenchBody},
	}
}

func (r etagRoute) request(tb testing.TB, ifNoneMatch string) *http.Request {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), r.method, r.path, strings.NewReader(r.body))
	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	return req
}

// BenchmarkETagRoutes measures the endpoints that answer a conditional request, for a flag set of 10, 100 and 1000
// flags: the full answer (`200`) and the answer to a request that holds the tag of the current body (`304`).
func BenchmarkETagRoutes(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})

		for _, route := range etagRoutes() {
			first := httptest.NewRecorder()
			rig.handler.ServeHTTP(first, route.request(b, ""))
			require.Equal(b, http.StatusOK, first.Code, route.name)

			tag := first.Header().Get("ETag")
			require.NotEmpty(b, tag, route.name)

			for _, tt := range []struct {
				name        string
				ifNoneMatch string
				want        int
			}{
				{name: "200", want: http.StatusOK},
				{name: "304", ifNoneMatch: tag, want: http.StatusNotModified},
			} {
				b.Run(route.name+"/flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
					lean := newLeanRequest(b, route.method, route.path, route.body, tt.ifNoneMatch)

					b.ReportAllocs()

					var code int

					for b.Loop() {
						code = lean.serve(rig.handler)
					}

					require.Equal(b, tt.want, code)
				})
			}
		}
	}
}

// A request that holds the tag of the current body is answered with nothing built: the allocations of the 304 of the
// flag change and of the configuration endpoints are the same for 10 and for 1000 flags. The full answer is made once
// for the flag set and sent (or assembled from the encodings of the flags, one allocation for the whole body), so it
// allocates the same for 10 and for 1000 flags too, and no more than a few dozen. It is not parallel on purpose:
// AllocsPerRun counts the allocations of the parallel tests too, and a test that changes the working directory (which
// is process wide) cannot be parallel.
func TestETagRoutes_AllocationsBudget(t *testing.T) {
	t.Chdir(t.TempDir())

	small := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(10)})
	large := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(1000)})

	for _, route := range etagRoutes()[:2] {
		// the status of the last answer is kept, and asserted after the measure: what is measured is the real answer
		var sink int

		measure := func(rig *v2, tag string) float64 {
			return testing.AllocsPerRun(50, func() {
				rec := httptest.NewRecorder()
				rig.handler.ServeHTTP(rec, route.request(t, tag))
				sink = rec.Code
			})
		}

		tagOf := func(rig *v2) string {
			rec := httptest.NewRecorder()
			rig.handler.ServeHTTP(rec, route.request(t, ""))
			require.Equal(t, http.StatusOK, rec.Code, route.name)

			return rec.Header().Get("ETag")
		}

		notModifiedSmall := measure(small, tagOf(small))

		assert.Equal(t, http.StatusNotModified, sink, route.name+": 10 flags, tag")

		notModifiedLarge := measure(large, tagOf(large))

		assert.Equal(t, http.StatusNotModified, sink, route.name+": 1000 flags, tag")

		evaluatedSmall := measure(small, "")

		assert.Equal(t, http.StatusOK, sink, route.name+": 10 flags, no tag")

		evaluated := measure(large, "")

		assert.Equal(t, http.StatusOK, sink, route.name+": 1000 flags, no tag")

		// the race detector adds an allocation or two to a run, whatever the flags
		assert.InDelta(t, notModifiedSmall, notModifiedLarge, 3, route.name+": the 304 does not allocate per flag")
		assert.InDelta(t, evaluatedSmall, evaluated, 3, route.name+": the full answer does not allocate per flag")
		assert.Less(t, evaluated, float64(100), route.name+": the full answer allocates a few dozen objects")
		t.Logf("%s: 304 of 10 flags %v allocs, 304 of 1000 flags %v allocs, 200 of 1000 flags %v allocs",
			route.name, notModifiedSmall, notModifiedLarge, evaluated)
	}
}
