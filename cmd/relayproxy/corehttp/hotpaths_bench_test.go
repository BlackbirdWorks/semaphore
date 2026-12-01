package corehttp_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

const (
	hotContextBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
	hotEvalBody    = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}},"defaultValue":false}`
	hotAllBody     = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`
	hotEventFormat = `{"kind":"feature","contextKind":"user","userKey":"client","creationDate":1680246000,` +
		`"key":"flag-0","variation":"A","value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}`
)

// rewindBody is a request body that a benchmark rewinds: sending the same request again costs no allocation, so the
// number of a benchmark is the one of the handler chain and not the one of building a request and a recorder.
type rewindBody struct {
	reader bytes.Reader
}

func (b *rewindBody) Read(p []byte) (int, error) { return b.reader.Read(p) }
func (*rewindBody) Close() error                 { return nil }

// leanRequest is one request that is sent over and over through the handler chain of the relay, with the writer that
// keeps the status only.
type leanRequest struct {
	req  *http.Request
	body *rewindBody
	sink sinkWriter
	data []byte
}

func newLeanRequest(tb testing.TB, method, path, body, ifNoneMatch string) *leanRequest {
	tb.Helper()

	lean := &leanRequest{data: []byte(body), sink: sinkWriter{header: http.Header{}}}

	req, err := http.NewRequestWithContext(tb.Context(), method, path, http.NoBody)
	require.NoError(tb, err)

	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	if body != "" {
		lean.body = &rewindBody{}
		req.Body = lean.body
		req.ContentLength = int64(len(body))
	}

	lean.req = req

	return lean
}

// prepare rewinds the request and clears the writer, for the next call of a handler.
func (l *leanRequest) prepare() (http.ResponseWriter, *http.Request) {
	l.sink.reset()

	if l.body != nil {
		l.body.reader.Reset(l.data)
	}

	return &l.sink, l.req
}

// call sends the request once more through a handler that returns an error, and returns the status and the error. The
// caller checks the error with a plain if and calls require only on failure: require costs 150 ns a call, which a
// benchmark of 5 µs must not measure.
func (l *leanRequest) call(handler func(http.ResponseWriter, *http.Request) error) (int, error) {
	err := handler(l.prepare())

	return l.sink.status, err
}

// serve sends the request once more through the handler and returns the status.
func (l *leanRequest) serve(handler http.Handler) int {
	handler.ServeHTTP(l.prepare())

	return l.sink.status
}

// requestSource builds one request for each goroutine of a RunParallel before the timer starts, so that no goroutine
// of the benchmark builds one (a failed `require` must run on the goroutine of the benchmark). It hands them out one
// by one.
func requestSource(build func() *leanRequest) func() *leanRequest {
	items := make([]*leanRequest, runtime.GOMAXPROCS(0))
	for i := range items {
		items[i] = build()
	}

	var next atomic.Int64

	return func() *leanRequest { return items[next.Add(1)-1] }
}

// hotRoute is one endpoint of the hot paths, as a client calls it on the flag set of many flags.
type hotRoute struct {
	name   string
	method string
	path   string
	body   string
	// minFlags is the number of flags the flag set needs for the route (the flags 1 and 2 have a query and a percentage).
	minFlags int
	// conditional says that a request with the tag of the answer gets a 304.
	conditional bool
}

func hotRoutes() []hotRoute {
	return []hotRoute{
		{
			name:   "ofrep-single-static",
			method: http.MethodPost,
			path:   "/ofrep/v1/evaluate/flags/flag-0",
			body:   hotContextBody,
		},
		{
			name: "ofrep-single-query", method: http.MethodPost, path: pathSingleQuery,
			body: hotContextBody, minFlags: 2,
		},
		{
			name: "ofrep-single-percentage", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/flag-2",
			body: hotContextBody, minFlags: 3,
		},
		{name: routeBulk, method: http.MethodPost, path: pathBulk, body: hotContextBody, conditional: true},
		{name: routeEval, method: http.MethodPost, path: "/v1/feature/flag-0/eval", body: hotEvalBody},
		{name: "allflags", method: http.MethodPost, path: pathAllFlags, body: hotAllBody},
		{name: routeChange, method: http.MethodGet, path: pathChange, conditional: true},
		{name: "flag-configuration", method: http.MethodPost, path: pathConfig, body: `{}`, conditional: true},
	}
}

// hotSizes are the sizes of the flag sets of the hot path benchmarks.
func hotSizes() []int { return []int{1, 100, 1000} }

// BenchmarkHotPaths measures every endpoint of the evaluation hot path through the whole handler chain of the relay
// (authentication, routing, middleware, handler, encoding) without a network, for a flag set of 1, 100 and 1000 flags:
// serial, and from all the cores at once (the production shape). The conditional endpoints run their `200` and their
// `304` (a request with the tag of the answer). The request is built once and sent again, and the writer keeps the
// status only, so what is measured is the handler chain.
func BenchmarkHotPaths(b *testing.B) {
	for _, flags := range hotSizes() {
		rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})

		for _, route := range hotRoutes() {
			if flags < max(route.minFlags, 1) {
				continue
			}

			first := newLeanRequest(b, route.method, route.path, route.body, "")
			require.Equal(b, http.StatusOK, first.serve(rig.handler), route.name)

			variants := []struct {
				name        string
				ifNoneMatch string
				want        int
			}{{name: "200", want: http.StatusOK}}

			if route.conditional {
				rec := newLeanRequest(b, route.method, route.path, route.body, "")
				require.Equal(b, http.StatusOK, rec.serve(rig.handler), route.name)

				tag := rec.sink.header.Get("ETag")
				require.NotEmpty(b, tag, route.name)

				variants = append(variants, struct {
					name        string
					ifNoneMatch string
					want        int
				}{name: "304", ifNoneMatch: tag, want: http.StatusNotModified})
			}

			for _, tt := range variants {
				prefix := route.name + "/flags=" + strconv.Itoa(flags) + "/" + tt.name

				b.Run(prefix+"/serial", func(b *testing.B) {
					lean := newLeanRequest(b, route.method, route.path, route.body, tt.ifNoneMatch)

					b.ReportAllocs()

					var status int

					for b.Loop() {
						status = lean.serve(rig.handler)
					}

					require.Equal(b, tt.want, status)
				})

				b.Run(prefix+"/parallel", func(b *testing.B) {
					source := requestSource(func() *leanRequest {
						return newLeanRequest(b, route.method, route.path, route.body, tt.ifNoneMatch)
					})

					var failures atomic.Int64

					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						lean := source()

						for pb.Next() {
							if lean.serve(rig.handler) != tt.want {
								failures.Add(1)
							}
						}
					})
					require.Zero(b, failures.Load(), "the answers with another status")
				})
			}
		}
	}
}

// BenchmarkRefusalParallel is the refusal of a request for its API key from all the cores at once, through the whole
// handler chain: a wrong key, a missing key, a key of 64 KiB, and a malformed Authorization header, on the endpoints
// that clients call most. The rows of BenchmarkRefusal are the serial ones.
func BenchmarkRefusalParallel(b *testing.B) {
	rig := newV2(b)
	handler, _ := rig.chain(b)

	endpoints := []refusalEndpoint{refusalEndpoints()[0], refusalEndpoints()[1], refusalEndpoints()[2]}

	for _, endpoint := range endpoints {
		for _, tt := range refusalCases() {
			if tt.valid || tt.bodyBytes > 0 {
				continue
			}

			b.Run(endpoint.name+"/"+tt.name, func(b *testing.B) {
				source := requestSource(func() *leanRequest {
					req, body := newRefusalRequest(b, &endpoint, &tt)
					lean := &leanRequest{
						req:  req,
						data: body,
						body: &rewindBody{},
						sink: sinkWriter{header: http.Header{}},
					}
					req.Body = lean.body

					return lean
				})

				var failures atomic.Int64

				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					lean := source()

					for pb.Next() {
						if lean.serve(handler) != tt.want {
							failures.Add(1)
						}
					}
				})
				require.Zero(b, failures.Load(), "the answers with another status")
			})
		}
	}
}

// BenchmarkCollector measures the accept path of the event collector, `POST /v1/data/collector`, through the whole
// handler chain with 1, 100 and 10000 events in the request. The exporters of the core take the events and keep
// nothing, so the cost is the one of reading, decoding and handing over the events.
func BenchmarkCollector(b *testing.B) {
	rig := buildV2(b, &v2Options{flags: loadtest.ManyFlagsYAML(10)},
		func(string, exporter.Config, *slog.Logger) events.EventManager { return sinkManager{} })

	for _, count := range []int{1, 100, 10000} {
		body := `{"meta":{},"events":[` + strings.TrimSuffix(strings.Repeat(hotEventFormat+",", count), ",") + `]}`

		b.Run("events="+strconv.Itoa(count)+"/serial", func(b *testing.B) {
			lean := newLeanRequest(b, http.MethodPost, pathCollector, body, "")

			b.ReportAllocs()

			var status int

			for b.Loop() {
				status = lean.serve(rig.handler)
			}

			require.Equal(b, http.StatusOK, status)
		})

		b.Run("events="+strconv.Itoa(count)+"/parallel", func(b *testing.B) {
			source := requestSource(func() *leanRequest {
				return newLeanRequest(b, http.MethodPost, pathCollector, body, "")
			})

			var failures atomic.Int64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				lean := source()

				for pb.Next() {
					if lean.serve(rig.handler) != http.StatusOK {
						failures.Add(1)
					}
				}
			})
			require.Zero(b, failures.Load(), "the answers with another status")
		})
	}
}

// BenchmarkReload measures the swap of a generation in the running relay for a flag set of 1000 and 10000 flags: the
// control plane publishes a generation whose flags object changed, the reader fetches and checks it, the engine
// parses, validates and builds the flag set and swaps it in. The two variants of the flags alternate, so every round
// changes the object. The published files are written outside the timed section.
func BenchmarkReload(b *testing.B) {
	for _, flags := range []int{1000, 10000} {
		b.Run("flags="+strconv.Itoa(flags), func(b *testing.B) {
			rig := newV2With(b, &v2Options{flags: loadtest.ManyFlagsYAML(flags)})
			variants := [2][]byte{
				[]byte(loadtest.ManyFlagsYAML(flags)),
				[]byte(
					loadtest.ManyFlagsYAML(
						flags,
					) + "extra-flag:\n  variations: {A: true, B: false}\n  defaultRule: {variation: A}\n",
				),
			}

			b.ReportAllocs()

			for i := 0; b.Loop(); i++ {
				b.StopTimer()

				rig.flags[flagsObject] = variants[(i+1)%2]
				rig.publish(b)

				b.StartTimer()

				rig.poll(b)
			}
		})
	}
}

// BenchmarkReloadChanged is BenchmarkReload for a flags object of which a given share of the flags changes in every
// round: none (the bytes of the object change, no flag does), 1% and every flag. The two variants alternate, so every
// round changes the object and the same flags.
func BenchmarkReloadChanged(b *testing.B) {
	for _, flags := range []int{1000, 10000} {
		for _, percent := range []int{0, 1, 100} {
			b.Run("flags="+strconv.Itoa(flags)+"/changed="+strconv.Itoa(percent)+"pct", func(b *testing.B) {
				base := loadtest.ManyFlagsYAMLChanged(flags, 0)
				other := loadtest.ManyFlagsYAMLChanged(flags, flags*percent/100)

				if percent == 0 {
					other += "# revision\n"
				}

				rig := newV2With(b, &v2Options{flags: base})
				variants := [2][]byte{[]byte(base), []byte(other)}

				b.ReportAllocs()

				for i := 0; b.Loop(); i++ {
					b.StopTimer()

					rig.flags[flagsObject] = variants[(i+1)%2]
					rig.publish(b)

					b.StartTimer()

					rig.poll(b)
				}
			})
		}
	}
}

// sinkManager is the manager of the exporters of the benchmarks that take the events and keep nothing.
type sinkManager struct{ exporter.NoDrops }

func (sinkManager) AddEvent(events.Event)      {}
func (sinkManager) QueueEvents([]events.Event) {}
func (sinkManager) Start()                     {}
func (sinkManager) Stop()                      {}

// pathSingleQuery is the single evaluation of the flag of the query rows.
const pathSingleQuery = "/ofrep/v1/evaluate/flags/flag-1"
