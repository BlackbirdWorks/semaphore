package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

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
		{name: "flag-change", method: http.MethodGet, path: pathChange},
		{name: "flag-configuration", method: http.MethodPost, path: pathConfig, body: `{}`},
		{name: "flag-configuration-list", method: http.MethodPost, path: pathConfig,
			body: `{"flags":["flag-1","flag-2","flag-3"]}`},
		{name: "ofrep-bulk", method: http.MethodPost, path: pathBulk, body: etagBenchBody},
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
					b.ReportAllocs()

					var code int

					for b.Loop() {
						rec := httptest.NewRecorder()
						rig.handler.ServeHTTP(rec, route.request(b, tt.ifNoneMatch))
						code = rec.Code
					}

					require.Equal(b, tt.want, code)
				})
			}
		}
	}
}
