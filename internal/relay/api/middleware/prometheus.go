package middleware

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// sizeBuckets are the buckets of the size histograms: 1 KiB to 10 MiB.
func sizeBuckets() []float64 {
	const (
		kb = 1 << 10
		mb = 1 << 20
	)

	return []float64{1 * kb, 2 * kb, 5 * kb, 10 * kb, 100 * kb, 500 * kb, 1 * mb, 2.5 * mb, 5 * mb, 10 * mb}
}

// PrometheusConfig is the configuration of the HTTP metrics.
type PrometheusConfig struct {
	// Registerer receives the metrics.
	Registerer prometheus.Registerer
	// HistogramOptsFunc changes the options of every histogram.
	HistogramOptsFunc func(opts prometheus.HistogramOpts) prometheus.HistogramOpts
	// Subsystem is the subsystem of the names of the metrics.
	Subsystem string
}

// RoutePattern returns the route that served the request, in the form of the labels of the metrics: the path
// template with its parameters written ":name" ("/v1/feature/:flagKey/eval"), or the path of the request when no
// route matched (the mux answers it with the pattern "/").
func RoutePattern(r *http.Request) string {
	if namesPath(r.Pattern) {
		return r.URL.Path
	}

	return routeLabel(routeOf(r.Pattern))
}

// routeOf is the path part of a mux pattern, which may start with a method.
func routeOf(pattern string) string {
	if _, route, found := strings.Cut(pattern, " "); found {
		return route
	}

	return pattern
}

// namesPath says that the pattern is no route of the mux: the request that has it is labelled by its path.
func namesPath(pattern string) bool {
	route := routeOf(pattern)

	return route == "" || route == "/"
}

// routeLabel writes the parameters of a mux pattern ":name", a rest-of-path parameter "*", and drops the "{$}" that
// anchors a path ending with a slash.
func routeLabel(pattern string) string {
	var b strings.Builder

	for {
		start := strings.IndexByte(pattern, '{')
		if start < 0 {
			break
		}

		end := strings.IndexByte(pattern[start:], '}')
		if end < 0 {
			break
		}

		b.WriteString(pattern[:start])

		name := pattern[start+1 : start+end]
		switch {
		case name == "$":
		case strings.HasSuffix(name, "..."):
			b.WriteString("*")
		default:
			b.WriteString(":" + name)
		}

		pattern = pattern[start+end+1:]
	}

	b.WriteString(pattern)

	return b.String()
}

// Prometheus measures the requests: how many, how long, how big the requests and the responses are, by status
// code, method, host and route (the route, not the path, so the number of series stays bounded).
func Prometheus(cfg PrometheusConfig) (Func, error) {
	if cfg.HistogramOptsFunc == nil {
		cfg.HistogramOptsFunc = func(opts prometheus.HistogramOpts) prometheus.HistogramOpts { return opts }
	}

	labels := []string{"code", "method", "host", "url"}

	requestCount := prometheus.NewCounterVec(prometheus.CounterOpts{
		Subsystem: cfg.Subsystem,
		Name:      "requests_total",
		Help:      "How many HTTP requests processed, partitioned by status code and HTTP method.",
	}, labels)
	requestDuration := prometheus.NewHistogramVec(cfg.HistogramOptsFunc(prometheus.HistogramOpts{
		Subsystem: cfg.Subsystem,
		Name:      "request_duration_seconds",
		Help:      "The HTTP request latencies in seconds.",
		Buckets:   prometheus.DefBuckets,
	}), labels)
	responseSize := prometheus.NewHistogramVec(cfg.HistogramOptsFunc(prometheus.HistogramOpts{
		Subsystem: cfg.Subsystem,
		Name:      "response_size_bytes",
		Help:      "The HTTP response sizes in bytes.",
		Buckets:   sizeBuckets(),
	}), labels)

	requestSize := prometheus.NewHistogramVec(cfg.HistogramOptsFunc(prometheus.HistogramOpts{
		Subsystem: cfg.Subsystem,
		Name:      "request_size_bytes",
		Help:      "The HTTP request sizes in bytes.",
		Buckets:   sizeBuckets(),
	}), labels)
	for _, c := range []prometheus.Collector{requestCount, requestDuration, responseSize, requestSize} {
		err := cfg.Registerer.Register(c)
		if err != nil {
			return nil, fmt.Errorf("register prometheus collector: %w", err)
		}
	}

	// the host and the path of a request that no route serves come from the client: the number of values of these
	// labels is bounded, the others are counted as "other". The method is the client's too: only the standard ones
	// have a label.
	hosts, paths := newLabelGuard(maxClientLabelValues), newLabelGuard(maxClientLabelValues)
	routes := &routeLabels{}
	// the recorders of the requests that are being served: one is taken for the length of a request, and given back
	// when the handler has returned and its status and size are read
	recorders := &sync.Pool{New: func() any { return &recorder{} }}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqSize := approximateRequestSize(r)
			rec, _ := recorders.Get().(*recorder)
			rec.ResponseWriter = w
			start := time.Now()

			next.ServeHTTP(rec, r)

			elapsed := time.Since(start).Seconds()
			status, size := rec.Status(), rec.Size()

			// nothing keeps the recorder once the handler has returned (a hijacked connection is the connection, a
			// stream ends with the handler): it is emptied, so it holds neither the writer nor a count
			*rec = recorder{}
			recorders.Put(rec)

			// only a request that was served (below 400) takes a new slot: a flood of refused requests (a wrong key, a
			// path that no route serves) can not fill the slots and turn the label of a real host into "other".
			admit := status < http.StatusBadRequest

			values := [...]string{
				statusValue(status),
				methodValue(r.Method),
				hosts.value(r.Host, admit),
				routeValue(r, routes, paths, admit),
			}

			durObs, durErr := requestDuration.GetMetricWithLabelValues(values[:]...)
			if durErr == nil {
				durObs.Observe(elapsed)
			}

			cntObs, cntErr := requestCount.GetMetricWithLabelValues(values[:]...)
			if cntErr == nil {
				cntObs.Inc()
			}

			reqObs, reqErr := requestSize.GetMetricWithLabelValues(values[:]...)
			if reqErr == nil {
				reqObs.Observe(float64(reqSize))
			}

			respObs, respErr := responseSize.GetMetricWithLabelValues(values[:]...)
			if respErr == nil {
				respObs.Observe(float64(size))
			}
		})
	}, nil
}

// maxClientLabelValues is how many distinct values of a label that the client chooses (the host, the path that no
// route serves) get a series each.
const maxClientLabelValues = 64

// otherLabel is the value of a label that is past its limit.
const otherLabel = "other"

// routeValue is the url label of a request: its route, or its path when no route serves it (a guarded value: the path
// is the client's).
func routeValue(r *http.Request, routes *routeLabels, paths *labelGuard, admit bool) string {
	route := routes.pattern(r)

	if namesPath(r.Pattern) {
		route = paths.value(route, admit)
	}

	return strings.ToValidUTF8(route, "\uFFFD")
}

// statusValue is the code label of a status: the text of the number, without building it for the usual ones.
func statusValue(status int) string {
	switch status {
	case http.StatusOK:
		return "200"
	case http.StatusNoContent:
		return "204"
	case http.StatusNotModified:
		return "304"
	case http.StatusBadRequest:
		return "400"
	case http.StatusUnauthorized:
		return "401"
	case http.StatusForbidden:
		return "403"
	case http.StatusNotFound:
		return "404"
	case http.StatusRequestEntityTooLarge:
		return "413"
	case http.StatusInternalServerError:
		return "500"
	default:
		return strconv.Itoa(status)
	}
}

// maxRouteLabels is the number of route labels that are kept. The mux sets the pattern of a request from the
// patterns it was given, so there are as many as there are routes; the limit only guards against a mux that
// does otherwise.
const maxRouteLabels = 1024

// routeLabels keeps the label of each pattern of the mux, so that a request does not build it again.
type routeLabels struct {
	labels sync.Map
	count  atomic.Int64
}

// pattern is [RoutePattern] of the request, built once for each pattern of the mux. A pattern that names the path (the
// one of a request that no route serves) is not kept: its label is the path of the request.
func (l *routeLabels) pattern(r *http.Request) string {
	if label, ok := l.labels.Load(r.Pattern); ok {
		text, _ := label.(string)

		return text
	}

	label := RoutePattern(r)
	if !namesPath(r.Pattern) && l.count.Load() < maxRouteLabels {
		l.count.Add(1)
		l.labels.Store(strings.Clone(r.Pattern), label)
	}

	return label
}

// methodValue is the method label of a request: the method when it is a standard one, "other" for a token that the
// client made up (any token is a valid method for net/http: a series for each would grow without bound).
func methodValue(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete,
		http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	default:
		return otherLabel
	}
}

// labelGuard limits the number of values of a label that the client chooses: the first limit values that come with a
// served request are kept, every other value is "other". Its memory is bounded by the limit.
type labelGuard struct {
	seen  map[string]struct{}
	limit int
	mu    sync.RWMutex
}

func newLabelGuard(limit int) *labelGuard {
	return &labelGuard{seen: make(map[string]struct{}, limit), limit: limit}
}

func (g *labelGuard) value(label string, admit bool) string {
	g.mu.RLock()
	_, ok := g.seen[label]
	g.mu.RUnlock()

	if ok {
		return label
	}

	if !admit {
		return otherLabel
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if _, ok = g.seen[label]; ok {
		return label
	}

	if len(g.seen) >= g.limit {
		return otherLabel
	}

	g.seen[strings.Clone(label)] = struct{}{}

	return label
}

func approximateRequestSize(r *http.Request) int {
	size := 0
	if r.URL != nil {
		size = len(r.URL.Path)
	}

	size += len(r.Method) + len(r.Proto)
	for name, values := range r.Header {
		size += len(name)
		for _, value := range values {
			size += len(value)
		}
	}

	size += len(r.Host)
	if r.ContentLength != -1 {
		size += int(r.ContentLength)
	}

	return size
}

// recorder remembers the status and the number of body bytes that were sent.
//
// A recorder is pooled: when the handler has returned it is emptied and handed to the next request. A handler must not
// use the writer it was given after it returns, as net/http already requires. The recorder does not guard against it,
// and no guard could be sound: a write after the reset would find no writer (a panic), and a write after the next
// request took the recorder would reach the response of another client. Such a write is a bug of the handler.
type recorder struct {
	http.ResponseWriter

	status int
	size   int64
}

// Status returns the status sent to the client: 200 when the handler wrote a body (or nothing) without a status.
func (r *recorder) Status() int {
	if r.status == 0 {
		return http.StatusOK
	}

	return r.status
}

// Size returns the number of body bytes sent.
func (r *recorder) Size() int64 { return r.size }

// WriteHeader records the status, informational statuses are not final.
func (r *recorder) WriteHeader(code int) {
	if r.status == 0 && (code >= http.StatusOK || code == http.StatusSwitchingProtocols) {
		r.status = code
	}

	r.ResponseWriter.WriteHeader(code)
}

// Write sends the body and counts it.
func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}

	written, err := r.ResponseWriter.Write(b)
	r.size += int64(written)

	if err != nil {
		return written, fmt.Errorf("writing the response body: %w", err)
	}

	return written, nil
}

// WriteString sends a string body without copying it when the writer behind takes one (a refusal is a constant).
func (r *recorder) WriteString(str string) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}

	written, err := io.WriteString(r.ResponseWriter, str)
	r.size += int64(written)

	if err != nil {
		return written, fmt.Errorf("writing the response body: %w", err)
	}

	return written, nil
}

// Unwrap lets [http.ResponseController] reach the underlying writer (flush, hijack, deadlines).
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Flush sends the buffered data to the client.
func (r *recorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
