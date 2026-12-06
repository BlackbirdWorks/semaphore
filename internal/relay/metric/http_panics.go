package metric

import prom "github.com/prometheus/client_golang/prometheus"

// labelListener is the label of the listener a series belongs to.
const labelListener = "listener"

const (
	// ListenerAPI is the value of the listener label for the main (API) listener, like the TLS certificate series.
	ListenerAPI = "api"
	// ListenerOps is the value of the listener label for the ops listener.
	ListenerOps = "ops"

	// PanicLayerHandler is the value of the layer label for a panic of a handler, recovered next to it: the request
	// log and the access log see it.
	PanicLayerHandler = "handler"
	// PanicLayerMiddleware is the value of the layer label for a panic of the middleware around the handlers (the
	// access log, the metrics, CORS), recovered by the outermost guard of the listener.
	PanicLayerMiddleware = "middleware"
)

// newHTTPPanics builds the counter of the recovered panics of a request, with every series present at zero so that an
// alert on a rise sees the first panic.
func newHTTPPanics() *prom.CounterVec {
	vec := prom.NewCounterVec(prom.CounterOpts{
		Name: "http_panics_recovered_total",
		Help: "Panics of a request that the relay recovered and kept serving, by listener (api, ops) and layer " +
			"(handler: a handler; middleware: the middleware around the handlers). A handler panic after the " +
			"response had started is logged and not counted.",
		Subsystem: SubSystem,
	}, []string{labelListener, "layer"})

	for _, listener := range []string{ListenerAPI, ListenerOps} {
		for _, layer := range []string{PanicLayerHandler, PanicLayerMiddleware} {
			vec.WithLabelValues(listener, layer)
		}
	}

	return vec
}
