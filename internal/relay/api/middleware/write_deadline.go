package middleware

import (
	"net/http"
	"time"
)

// WriteDeadline gives every response that skip does not name a time to be written: the connection of a client that
// does not read its answer is closed when the time is up, instead of holding the handler and the connection for ever.
// The deadline is set on the connection from real time (the runtime enforces it), when the request is accepted; a
// response writer that can not set it (no [http.ResponseController] support) is served as before. A duration of zero or
// less sets none. Streams are long-lived by design: skip names them.
func WriteDeadline(timeout time.Duration, skip func(*http.Request) bool) Func {
	return func(next http.Handler) http.Handler {
		if timeout <= 0 {
			return next
		}

		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if skip == nil || !skip(r) {
				_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout))
			}

			next.ServeHTTP(w, r)
		})
	}
}
