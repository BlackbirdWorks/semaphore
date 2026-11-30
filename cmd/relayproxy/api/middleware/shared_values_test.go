package middleware_test

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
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
			handler := middleware.VersionHeader("v1", false)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if changing {
					tt.change(w.Header())
				}
			}))

			first := serve(handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
			changing = false
			second := serve(handler, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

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
		{name: "no other value", wantVary: []string{"Origin"}},
		{name: "a value of an earlier middleware", before: "Accept", wantVary: []string{"Accept", "Origin"}},
		{name: "a value of the handler", after: "Accept-Encoding", wantVary: []string{"Origin", "Accept-Encoding"}},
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

			first := serve(before, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
			changing = false
			second := serve(before, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

			assert.Equal(t, tt.wantVary, first.Header().Values("Vary"))
			assert.Equal(t, []string{"Origin"}, second.Header().Values("Vary"))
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

		for _, m := range family.GetMetric() {
			var code, route string

			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case "code":
					code = l.GetValue()
				case "url":
					route = l.GetValue()
				}
			}

			out[code+" "+route] += int(m.GetCounter().GetValue())
		}
	}

	return out
}

// The recorder of a request is taken from a pool and given back when the handler has returned. Requests of every kind
// at once (an answer with a body, one without, a refusal, a stream that flushes in pieces, a connection that is
// hijacked) are each counted with their own status: a recorder that kept the status or the writer of an earlier
// request, or one that was given back while a request still used it, fails here, and under the race detector.
func TestPrometheus_RecordersAreNotShared(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()

	prom, err := middleware.Prometheus(middleware.PrometheusConfig{Registerer: reg, Subsystem: "sub"})
	require.NoError(t, err)

	const chunks = 3

	mux := http.NewServeMux()
	mux.HandleFunc("GET /plain", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("plain")) })
	mux.HandleFunc("GET /unchanged", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotModified) })
	mux.HandleFunc("GET /refused", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("no"))
	})
	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, _ *http.Request) {
		flusher := http.NewResponseController(w)

		for range chunks {
			_, _ = w.Write([]byte("chunk"))
			_ = flusher.Flush()
		}
	})
	mux.HandleFunc("GET /hijack", func(w http.ResponseWriter, _ *http.Request) {
		conn, rw, hijackErr := http.NewResponseController(w).Hijack()
		if hijackErr != nil {
			return
		}

		defer conn.Close()

		_, _ = rw.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nraw!")
		_ = rw.Flush()
	})

	server := httptest.NewServer(prom(mux))
	t.Cleanup(server.Close)

	const (
		workers  = 8
		perRoute = 25
	)

	paths := []string{"/plain", "/unchanged", "/refused", "/stream", "/hijack"}
	wantStatus := map[string]int{
		"/plain": http.StatusOK, "/unchanged": http.StatusNotModified, "/refused": http.StatusUnauthorized,
		"/stream": http.StatusOK, "/hijack": http.StatusOK,
	}

	var wg sync.WaitGroup

	for worker := range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
			defer client.CloseIdleConnections()

			for round := range perRoute {
				path := paths[(worker+round)%len(paths)]

				req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
				if !assert.NoError(t, reqErr) {
					return
				}

				resp, doErr := client.Do(req)
				if !assert.NoError(t, doErr, path) {
					return
				}

				assert.Equal(t, wantStatus[path], resp.StatusCode, path)

				_, _ = bufio.NewReader(resp.Body).WriteTo(discard{})
				_ = resp.Body.Close()
			}
		}()
	}

	wg.Wait()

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

// discard is an io.Writer that takes everything.
type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

