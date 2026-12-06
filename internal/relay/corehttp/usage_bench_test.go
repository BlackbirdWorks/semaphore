package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

// BenchmarkUsageETagRoutes is the bulk rows of [BenchmarkETagRoutes] with an exporter of usage records configured:
// every answer, a 200 or a 304, is counted for each of its flags. It reports; it asserts no budget.
func BenchmarkUsageETagRoutes(b *testing.B) {
	for _, flags := range []int{10, 100, 1000} {
		rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags), usage: &usageOptions{}})

		first := httptest.NewRecorder()
		rig.handler.ServeHTTP(first, etagRoutes()[3].request(b, ""))
		require.Equal(b, http.StatusOK, first.Code)

		tag := first.Header().Get("ETag")
		require.NotEmpty(b, tag)

		for _, tt := range []struct {
			name        string
			ifNoneMatch string
			want        int
		}{
			{name: "200", want: http.StatusOK},
			{name: "304", ifNoneMatch: tag, want: http.StatusNotModified},
		} {
			b.Run(routeBulk+"/flags="+strconv.Itoa(flags)+"/"+tt.name, func(b *testing.B) {
				lean := newLeanRequest(b, http.MethodPost, pathBulk, etagBenchBody, tt.ifNoneMatch)

				b.ReportAllocs()

				var code int

				for b.Loop() {
					code = lean.serve(rig.handler)
				}

				require.Equal(b, tt.want, code)
				require.Positive(b, rig.core.Usage().Stats().Pending, "the answers were counted")
			})
		}
	}
}

// BenchmarkUsageListed304 is the 304 of a request that names its flags, for a flag set of 1000 flags, with the usage
// counters off and on: the on rows count each named flag once. It reports; it asserts no budget.
func BenchmarkUsageListed304(b *testing.B) {
	const flags = 1000

	for _, named := range []int{10, 50, 200} {
		names := make([]string, 0, named)
		for i := range named {
			names = append(names, "flag-"+strconv.Itoa(i*(flags/named)))
		}

		body := bulkList(names...)

		for _, counted := range []bool{false, true} {
			opts := &v2Options{flags: loadtest.ManyFlagsYAML(flags)}
			if counted {
				opts.usage = &usageOptions{}
			}

			rig := newV2With(b, opts)

			first := newLeanRequest(b, http.MethodPost, pathBulk, body, "")
			require.Equal(b, http.StatusOK, first.serve(rig.handler))

			lean := newLeanRequest(b, http.MethodPost, pathBulk, body, rig.tagOf(b, body))

			name := "named=" + strconv.Itoa(named) + "/usage="
			if counted {
				name += "on"
			} else {
				name += "off"
			}

			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()

				var code int

				for b.Loop() {
					code = lean.serve(rig.handler)
				}

				require.Equal(b, http.StatusNotModified, code)
			})
		}
	}
}

// tagOf is the tag of the answer to a bulk request.
func (rig *v2) tagOf(tb testing.TB, body string) string {
	tb.Helper()

	_, header, _ := bulkPost(tb, rig, tenantKey, body, "")

	return header.Get("ETag")
}
