// Package connreuse is a test server that counts the connections it accepts, so that a test can show that two
// requests shared one.
package connreuse

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

// pieceSize is the size of one write of the body.
const pieceSize = 4 << 10

// Body is a body of size bytes.
func Body(size int) string { return strings.Repeat("x", size) }

// Server starts a server that answers every request with status and body, and returns its URL and a function that
// reports the number of connections accepted so far.
func Server(tb testing.TB, status int, body string) (string, func() int64) {
	tb.Helper()

	var accepted atomic.Int64

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(status)

		// the body goes out in pieces, so that a client that closes after the headers leaves some of it unread
		for body != "" {
			piece := body[:min(len(body), pieceSize)]
			body = body[len(piece):]

			//nolint:errcheck // best-effort write in test fake server
			_, _ = w.Write([]byte(piece))
			//nolint:errcheck // best-effort flush on client stream that may have disconnected
			_ = http.NewResponseController(w).Flush()
		}
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}
	}
	srv.Start()
	tb.Cleanup(srv.Close)

	return srv.URL, accepted.Load
}
