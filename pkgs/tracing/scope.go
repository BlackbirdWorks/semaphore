package tracing

// ScopeName is the name of the OpenTelemetry instrumentation scope of the relay proxy: the one scope of every span the
// relay starts itself (the request spans of its handlers and the roots of its background passes). The scope is a label
// only; what tells the work apart is [AttrWork] and [AttrComponent].
const ScopeName = "semaphore"
