package middleware

import (
	"fmt"
	"io"
	"maps"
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

		_, _ = b.WriteString(pattern[:start])

		name := pattern[start+1 : start+end]
		switch {
		case name == "$":
		case strings.HasSuffix(name, "..."):
			_, _ = b.WriteString("*")
		default:
			_, _ = b.WriteString(":" + name)
		}

		pattern = pattern[start+end+1:]
	}

	_, _ = b.WriteString(pattern)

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
	routes := newRouteLabels()
	series := newSeriesCache()
	vecs := httpMetricVecs{
		count:    requestCount,
		duration: requestDuration,
		reqSize:  requestSize,
		respSize: responseSize,
		series:   series,
	}

	// observe counts a request that ended: the code, the route and the sizes are the ones of the response as it was sent.
	observe := func(rec *recorder, r *http.Request, reqSize int, start time.Time) {
		elapsed := time.Since(start).Seconds()
		status, size := rec.Status(), rec.Size()

		// only a request that was served (below 400) takes a new slot: a flood of refused requests (a wrong key, a
		// path that no route serves) can not fill the slots and turn the label of a real host into "other".
		admit := status < http.StatusBadRequest

		key := metricKey{
			code:   statusValue(status),
			method: methodValue(r.Method),
			host:   hosts.value(r.Host, admit),
			url:    routeValue(r, routes, paths, admit),
		}

		if entry, ok := series.get(key); ok {
			entry.duration.Observe(elapsed)
			entry.count.Inc()
			entry.reqSize.Observe(float64(reqSize))
			entry.respSize.Observe(float64(size))

			return
		}

		vecs.observeAndCache(key, elapsed, float64(reqSize), float64(size))
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqSize := approximateRequestSize(r)
			// the recorder of the request: plain memory of the request, nothing is kept once the handler has returned
			rec := &recorder{ResponseWriter: w}
			start := time.Now()

			// A request whose handler panicked is counted too when its response had started: the recovery below
			// aborts the connection (http.ErrAbortHandler) after it logged the panic, and the client saw a
			// response (cut short), so the series shows it with the status that was sent. A panic that sent
			// nothing is not counted, as before. The deferred call does not recover: the panic goes on.
			ended := false

			defer func() {
				if ended || rec.status != 0 {
					observe(rec, r, reqSize, start)
				}
			}()

			next.ServeHTTP(rec, r)

			ended = true
		})
	}, nil
}

type httpMetricVecs struct {
	count    *prometheus.CounterVec
	duration *prometheus.HistogramVec
	reqSize  *prometheus.HistogramVec
	respSize *prometheus.HistogramVec
	series   *seriesCache
}

func (v httpMetricVecs) observeAndCache(key metricKey, elapsed, reqSize, respSize float64) {
	durObs, durErr := v.duration.GetMetricWithLabelValues(key.code, key.method, key.host, key.url)
	if durErr == nil {
		durObs.Observe(elapsed)
	}

	cntObs, cntErr := v.count.GetMetricWithLabelValues(key.code, key.method, key.host, key.url)
	if cntErr == nil {
		cntObs.Inc()
	}

	reqObs, reqErr := v.reqSize.GetMetricWithLabelValues(key.code, key.method, key.host, key.url)
	if reqErr == nil {
		reqObs.Observe(reqSize)
	}

	respObs, respErr := v.respSize.GetMetricWithLabelValues(key.code, key.method, key.host, key.url)
	if respErr == nil {
		respObs.Observe(respSize)
	}

	if durErr == nil && cntErr == nil && reqErr == nil && respErr == nil {
		v.series.put(key, httpMetricSeries{
			duration: durObs,
			count:    cntObs,
			reqSize:  reqObs,
			respSize: respObs,
		})
	}
}

// maxClientLabelValues is how many distinct values of a label that the client chooses (the host, the path that no
// route serves) get a series each.
const maxClientLabelValues = 64

// maxMetricSeries is how many resolved HTTP metric label tuples are kept in the lock-free cache.
const maxMetricSeries = 1024

// otherLabel is the value of a label that is past its limit.
const otherLabel = "other"

type metricKey struct {
	code   string
	method string
	host   string
	url    string
}

type httpMetricSeries struct {
	duration prometheus.Observer
	count    prometheus.Counter
	reqSize  prometheus.Observer
	respSize prometheus.Observer
}

// seriesCache maps a resolved label tuple to its pre-resolved Prometheus child metrics via copy-on-write snapshots so
// steady-state requests observe without taking a lock or hashing label strings.
type seriesCache struct {
	snap atomic.Pointer[map[metricKey]httpMetricSeries]
	mu   sync.Mutex
}

func newSeriesCache() *seriesCache {
	c := &seriesCache{}
	m := map[metricKey]httpMetricSeries{}
	c.snap.Store(&m)

	return c
}

func (c *seriesCache) get(key metricKey) (httpMetricSeries, bool) {
	s, ok := (*c.snap.Load())[key]

	return s, ok
}

func (c *seriesCache) put(key metricKey, series httpMetricSeries) {
	if len(*c.snap.Load()) >= maxMetricSeries {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	cur := *c.snap.Load()
	if _, ok := cur[key]; ok || len(cur) >= maxMetricSeries {
		return
	}

	next := make(map[metricKey]httpMetricSeries, len(cur)+1)
	maps.Copy(next, cur)

	cloned := metricKey{
		code:   strings.Clone(key.code),
		method: strings.Clone(key.method),
		host:   strings.Clone(key.host),
		url:    strings.Clone(key.url),
	}
	next[cloned] = series
	c.snap.Store(&next)
}

// routeValue is the url label of a request: its route, or its path when no route serves it (a guarded value: the path
// is the client's).
func routeValue(r *http.Request, routes *routeLabels, paths *labelGuard, admit bool) string {
	if route, ok := routes.cached(r.Pattern); ok {
		return route
	}

	if namesPath(r.Pattern) {
		return strings.ToValidUTF8(paths.value(r.URL.Path, admit), "\uFFFD")
	}

	return routes.store(r)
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

// routeLabels keeps the sanitized label of each pattern of the mux via copy-on-write snapshots so a steady-state
// request resolves its route label without locking or re-validating UTF-8.
type routeLabels struct {
	snap atomic.Pointer[map[string]string]
	mu   sync.Mutex
}

func newRouteLabels() *routeLabels {
	l := &routeLabels{}
	m := map[string]string{}
	l.snap.Store(&m)

	return l
}

func (l *routeLabels) cached(pattern string) (string, bool) {
	label, ok := (*l.snap.Load())[pattern]

	return label, ok
}

// store sanitizes [RoutePattern] once for a routed request and caches it under r.Pattern when below maxRouteLabels.
func (l *routeLabels) store(r *http.Request) string {
	label := strings.ToValidUTF8(RoutePattern(r), "\uFFFD")

	l.mu.Lock()
	defer l.mu.Unlock()

	cur := *l.snap.Load()
	if existing, ok := cur[r.Pattern]; ok {
		return existing
	}

	if len(cur) >= maxRouteLabels {
		return label
	}

	next := make(map[string]string, len(cur)+1)
	maps.Copy(next, cur)
	next[strings.Clone(r.Pattern)] = label
	l.snap.Store(&next)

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
// served request are kept, every other value is "other". Its memory is bounded by the limit, and steady-state reads
// are lock-free via a copy-on-write snapshot.
type labelGuard struct {
	snap  atomic.Pointer[map[string]struct{}]
	limit int
	mu    sync.Mutex
}

func newLabelGuard(limit int) *labelGuard {
	g := &labelGuard{limit: limit}
	m := make(map[string]struct{}, limit)
	g.snap.Store(&m)

	return g
}

func (g *labelGuard) value(label string, admit bool) string {
	if _, ok := (*g.snap.Load())[label]; ok {
		return label
	}

	if !admit {
		return otherLabel
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	cur := *g.snap.Load()
	if _, ok := cur[label]; ok {
		return label
	}

	if len(cur) >= g.limit {
		return otherLabel
	}

	next := make(map[string]struct{}, len(cur)+1)
	maps.Copy(next, cur)
	next[strings.Clone(label)] = struct{}{}
	g.snap.Store(&next)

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
func (r *recorder) Flush() { _ = r.FlushError() }

// FlushError sends the buffered data to the client and reports what the writer behind says, so
// [http.ResponseController] sees the real result (including "not supported"). A flush on a response that has not
// started sends the headers with the implicit 200: the recorder notes it, as it does for a write, so that a request
// that panics after such a flush (the connection is aborted) is counted with the status that was sent.
func (r *recorder) FlushError() error {
	err := http.NewResponseController(r.ResponseWriter).Flush()
	if err == nil && r.status == 0 {
		r.status = http.StatusOK
	}

	if err != nil {
		return fmt.Errorf("flushing the response: %w", err)
	}

	return nil
}
