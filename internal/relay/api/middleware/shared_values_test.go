package middleware_test

import (
	"bufio"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
)

const (
	// originValue is the value of Vary that the CORS middleware sets.
	originValue = "Origin"
	// subsystem is the subsystem of the metrics of the tests.
	subsystem = "sub"
)

// The middleware that set the same header on every response keep one slice of the value and give it to every
// response. These tests hold that to what a response can do with a header of its own: add to it, replace it, delete
// it, and set another one next to it, none of which may show in another response.

func TestVersionHeader_ResponsesDoNotShareValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change      func(h http.Header)
		name        string
		wantChanged []string
	}{
		{name: "no change", change: func(http.Header) {}, wantChanged: []string{"v1"}},
		{
			name:        "a value is added",
			change:      func(h http.Header) { h.Add(middleware.VersionHeaderName, "extra") },
			wantChanged: []string{"v1", "extra"},
		},
		{
			name:        "the value is replaced",
			change:      func(h http.Header) { h.Set(middleware.VersionHeaderName, "other") },
			wantChanged: []string{"other"},
		},
		{
			name:        "the value is deleted",
			change:      func(h http.Header) { h.Del(middleware.VersionHeaderName) },
			wantChanged: nil,
		},
		{
			name: "the legacy name is changed",
			change: func(h http.Header) {
				h.Add(middleware.LegacyVersionHeaderName, "extra")
				h[middleware.LegacyVersionHeaderName] = append(h[middleware.LegacyVersionHeaderName], "more")
			},
			wantChanged: []string{"v1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			changing := true
			handler := middleware.VersionHeader(
				"v1",
				false,
			)(
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if changing {
						tt.change(w.Header())
					}
				}),
			)

			first := serve(handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))
			changing = false
			second := serve(handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

			assert.Equal(t, tt.wantChanged, first.Header().Values(middleware.VersionHeaderName))
			assert.Equal(t, []string{"v1"}, second.Header().Values(middleware.VersionHeaderName))
			assert.Equal(t, []string{"v1"}, second.Header().Values(middleware.LegacyVersionHeaderName))
		})
	}
}

func TestCORS_VaryOfEachResponse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		before   string
		after    string
		wantVary []string
	}{
		{name: "no other value", wantVary: []string{originValue}},
		{name: "a value of an earlier middleware", before: "Accept", wantVary: []string{"Accept", originValue}},
		{name: "a value of the handler", after: "Accept-Encoding", wantVary: []string{originValue, "Accept-Encoding"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			changing := true
			handler := middleware.CORS()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if changing && tt.after != "" {
					w.Header().Add("Vary", tt.after)
				}
			}))
			before := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if changing && tt.before != "" {
					w.Header().Add("Vary", tt.before)
				}

				handler.ServeHTTP(w, r)
			})

			first := serve(before, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))
			changing = false
			second := serve(before, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))

			assert.Equal(t, tt.wantVary, first.Header().Values("Vary"))
			assert.Equal(t, []string{originValue}, second.Header().Values("Vary"))
		})
	}
}

// requestsOf reads the counters of the requests of a registry: the number of requests of each code and route.
func requestsOf(t *testing.T, reg *prometheus.Registry) map[string]int {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)

	out := map[string]int{}

	for _, family := range families {
		if family.GetName() != subRequests {
			continue
		}

		for _, series := range family.GetMetric() {
			var code, route string

			for _, label := range series.GetLabel() {
				switch label.GetName() {
				case "code":
					code = label.GetValue()
				case "url":
					route = label.GetValue()
				}
			}

			out[code+" "+route] += int(series.GetCounter().GetValue())
		}
	}

	return out
}

// The recorder of a request is memory of that request alone. Requests of every kind at once (an answer with a body,
// one without, a refusal, a stream that flushes in pieces, a connection that is hijacked) are each counted with their
// own status: a recorder that is shared between requests and kept the status or the writer of an earlier one fails
// here, and under the race detector.
func TestPrometheus_RecordersAreNotShared(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()

	prom, err := middleware.Prometheus(middleware.PrometheusConfig{
		Registerer:        reg,
		Subsystem:         subsystem,
		HistogramOptsFunc: nil,
	})
	require.NoError(t, err)

	const chunks = 3

	mux := http.NewServeMux()
	mux.HandleFunc("GET /plain", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("plain")) })
	mux.HandleFunc(
		"GET /unchanged",
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotModified) },
	)
	mux.HandleFunc("GET /refused", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("no"))
	})
	// every status that has a label of its own, and one that has none
	statuses := []struct {
		path   string
		status int
	}{
		{"/nocontent", http.StatusNoContent}, {"/bad", http.StatusBadRequest}, {"/forbidden", http.StatusForbidden},
		{"/missing", http.StatusNotFound}, {"/toolarge", http.StatusRequestEntityTooLarge},
		{"/boom", http.StatusInternalServerError}, {"/teapot", http.StatusTeapot},
	}

	for _, entry := range statuses {
		mux.HandleFunc("GET "+entry.path, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(entry.status) })
	}

	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, _ *http.Request) {
		flusher := http.NewResponseController(w)

		for range chunks {
			_, _ = w.Write([]byte("chunk"))
			_ = flusher.Flush()
		}
	})
	mux.HandleFunc("GET /hijack", func(w http.ResponseWriter, _ *http.Request) {
		conn, buffered, hijackErr := http.NewResponseController(w).Hijack()
		if hijackErr != nil {
			return
		}

		defer conn.Close()

		_, _ = buffered.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nraw!")
		_ = buffered.Flush()
	})

	// inflight counts the requests whose handler chain has not returned: a hijacked connection is closed by its handler
	// before the middleware records the request, so the client can be done while the server still has to count it
	var inflight sync.WaitGroup

	chain := prom(mux)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inflight.Add(1)
		defer inflight.Done()

		chain.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	const (
		workers  = 8
		perRoute = 25
	)

	paths := make([]string, 0, 5+len(statuses))
	paths = append(paths, "/plain", "/unchanged", "/refused", "/stream", "/hijack")
	wantStatus := map[string]int{
		"/plain": http.StatusOK, "/unchanged": http.StatusNotModified, "/refused": http.StatusUnauthorized,
		"/stream": http.StatusOK, "/hijack": http.StatusOK,
	}

	for _, entry := range statuses {
		paths = append(paths, entry.path)
		wantStatus[entry.path] = entry.status
	}

	var wg sync.WaitGroup

	// each worker keeps the first error it met in its own slot: the test goroutine reads them once all are done
	failures := make([]error, workers)

	for worker := range workers {
		wg.Go(func() {
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
			defer client.CloseIdleConnections()

			for round := range perRoute {
				path := paths[(worker+round)%len(paths)]

				getErr := getAndCheck(t, client, server.URL+path, wantStatus[path])
				if getErr != nil {
					failures[worker] = getErr

					return
				}
			}
		})
	}

	wg.Wait()
	// every handler that a client reached has returned, and its request is counted, once this returns
	inflight.Wait()

	require.NoError(t, errors.Join(failures...))

	// each route was asked for the same number of times by the same rule of the loop above
	counts := map[string]int{}

	for worker := range workers {
		for round := range perRoute {
			path := paths[(worker+round)%len(paths)]
			counts[strconv.Itoa(wantStatus[path])+" "+path]++
		}
	}

	assert.Equal(t, counts, requestsOf(t, reg))
}

// getAndCheck sends a GET request, checks the status of the answer and reads the body to its end. It returns the
// error of the request.
func getAndCheck(t *testing.T, client *http.Client, target string, wantStatus int) error {
	t.Helper()

	req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if reqErr != nil {
		return fmt.Errorf("request: %w", reqErr)
	}

	resp, doErr := client.Do(req)
	if doErr != nil {
		return fmt.Errorf("send: %w", doErr)
	}

	assert.Equal(t, wantStatus, resp.StatusCode, target)

	_, _ = bufio.NewReader(resp.Body).WriteTo(discard{})
	_ = resp.Body.Close()

	return nil
}

// discard is an [io.Writer] that takes everything.
type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
