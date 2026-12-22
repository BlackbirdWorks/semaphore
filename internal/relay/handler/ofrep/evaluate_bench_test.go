package ofrep_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// sinkWriter is a response writer that keeps the status only: the benchmark measures the handler, not a recorder.
type sinkWriter struct {
	header http.Header
	status int
}

// rewind is a request body that is read again and again.
type rewind struct{ reader bytes.Reader }

// benchRequest is one request that a benchmark sends over and over: building a request and a recorder per iteration
// would be most of what the benchmark measures.
type benchRequest struct {
	req  *http.Request
	body *rewind
	sink sinkWriter
	data []byte
}

func (w *sinkWriter) Header() http.Header { return w.header }

func (w *sinkWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}

	return len(p), nil
}

func (w *sinkWriter) WriteHeader(status int) { w.status = status }

func (r *rewind) Read(p []byte) (int, error) {
	got, err := r.reader.Read(p)
	if errors.Is(err, io.EOF) {
		return got, io.EOF
	}

	if err != nil {
		return got, fmt.Errorf("read: %w", err)
	}

	return got, nil
}

func (*rewind) Close() error { return nil }

func newBenchRequest(tb testing.TB, target string, data []byte, pathValue string) *benchRequest {
	tb.Helper()

	lean := &benchRequest{data: data, body: &rewind{}, sink: sinkWriter{header: http.Header{}}}
	lean.req = httptest.NewRequestWithContext(tb.Context(), http.MethodPost, target, io.NopCloser(http.NoBody))
	lean.req.Body = lean.body
	lean.req.ContentLength = int64(len(data))
	lean.req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	if pathValue != "" {
		lean.req.SetPathValue("flagKey", pathValue)
	}

	return lean
}

// prepare rewinds the request and clears the writer, for the next call of the handler.
func (l *benchRequest) prepare() (http.ResponseWriter, *http.Request) {
	clear(l.sink.header)

	l.sink.status = 0
	l.body.reader.Reset(l.data)

	return &l.sink, l.req
}

// call sends the request once more through a handler that returns an error. The caller checks the error with a plain
// if and calls require only on failure: require costs 150 ns a call, which a benchmark of 7 µs must not measure.
func (l *benchRequest) call(handler func(http.ResponseWriter, *http.Request) error) error {
	return handler(l.prepare())
}

// requestSource builds one request for each goroutine of a RunParallel before the timer starts, and hands them out one
// by one: the set-up of a goroutine is not part of the time or of the allocations of the benchmark.
func requestSource(build func() *benchRequest) func() *benchRequest {
	items := make([]*benchRequest, runtime.GOMAXPROCS(0))
	for i := range items {
		items[i] = build()
	}

	var next atomic.Int64

	return func() *benchRequest { return items[next.Add(1)-1] }
}

// BenchmarkEvaluate measures one OFREP single-flag evaluation through the handler, request binding and response
// writing included, serial and from all the cores. It guards the evaluation hot path: allocations per operation must
// not increase.
func BenchmarkEvaluate(b *testing.B) {
	cfg := relaymock.FileConfig(configFlagsLocation)
	flagsetManager := relaymock.NewDefault(b, &cfg)

	body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
	require.NoError(b, err)

	ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})

	b.Run("serial", func(b *testing.B) {
		lean := newBenchRequest(b, ofrepEvaluatePrefix+numberFlag, body, numberFlag)

		b.ReportAllocs()

		for b.Loop() {
			err = lean.call(ctrl.Evaluate)
			if err != nil {
				require.NoError(b, err)
			}
		}

		require.Equal(b, http.StatusOK, lean.sink.status)
	})

	b.Run("parallel", func(b *testing.B) {
		source := requestSource(func() *benchRequest {
			return newBenchRequest(b, ofrepEvaluatePrefix+numberFlag, body, numberFlag)
		})

		var failures atomic.Int64

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			lean := source()

			for pb.Next() {
				if ctrl.Evaluate(lean.prepare()) != nil || lean.sink.status != http.StatusOK {
					failures.Add(1)
				}
			}
		})
		require.Zero(b, failures.Load(), "the failed evaluations")
	})
}

// BenchmarkBulkEvaluate measures one OFREP bulk evaluation through the handler, serial and from all the cores. It
// guards the hot path of the bulk operation: allocations per operation must not increase, with or without a query
// string.
func BenchmarkBulkEvaluate(b *testing.B) {
	cfg := relaymock.FileConfig(configFlagsLocation)
	flagsetManager := relaymock.NewDefault(b, &cfg)

	body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
	require.NoError(b, err)

	ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, ofrep.EventStream{})

	for _, query := range []string{"", "?other=1"} {
		b.Run("query"+query+"/serial", func(b *testing.B) {
			lean := newBenchRequest(b, "/ofrep/v1/evaluate/flags"+query, body, "")

			b.ReportAllocs()

			for b.Loop() {
				err = lean.call(ctrl.BulkEvaluate)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, lean.sink.status)
		})

		b.Run("query"+query+"/parallel", func(b *testing.B) {
			source := requestSource(func() *benchRequest {
				return newBenchRequest(b, "/ofrep/v1/evaluate/flags"+query, body, "")
			})

			var failures atomic.Int64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				lean := source()

				for pb.Next() {
					if ctrl.BulkEvaluate(lean.prepare()) != nil || lean.sink.status != http.StatusOK {
						failures.Add(1)
					}
				}
			})
			require.Zero(b, failures.Load(), "the failed evaluations")
		})
	}
}

// BenchmarkBulkEventStream measures one OFREP bulk evaluation that advertises the event stream, for a caller with no
// API key and for one with a key (the URL then carries the key).
func BenchmarkBulkEventStream(b *testing.B) {
	cfg := relaymock.FileConfig(configFlagsLocation)
	flagsetManager := relaymock.NewDefault(b, &cfg)

	body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
	require.NoError(b, err)

	stream, err := ofrep.NewEventStream("https://relay.example.com/base", 30)
	require.NoError(b, err)

	ctrl := ofrep.NewOFREPEvaluate(flagsetManager, &metric.Metrics{}, stream)

	for _, withKey := range []bool{false, true} {
		name := "no-key"
		if withKey {
			name = "key"
		}

		b.Run(name, func(b *testing.B) {
			lean := newBenchRequest(b, "/ofrep/v1/evaluate/flags", body, "")
			if withKey {
				lean.req.Header.Set(helper.XAPIKeyHeader, "a+b&c=d")
			}

			b.ReportAllocs()

			for b.Loop() {
				err = lean.call(ctrl.BulkEvaluate)
				if err != nil {
					require.NoError(b, err)
				}
			}

			require.Equal(b, http.StatusOK, lean.sink.status)
		})
	}
}
