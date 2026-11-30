package manifestreader

// NoLifecycle is the lifecycle of a store that holds nothing to release: embed it to give [ObjectStore] its
// Close and CloseIdleConnections, and define the one that the store has (a method of the store wins over the
// embedded one).
//
// A wrapper of a store never embeds it: it forwards both methods to the store it wraps, so that a capability that
// is added to the port breaks the build of a wrapper that forgets it.
type NoLifecycle struct{}

// Close does nothing: there is no client to release.
func (NoLifecycle) Close() error { return nil }

// CloseIdleConnections does nothing: there is no pool of idle connections.
func (NoLifecycle) CloseIdleConnections() {}
