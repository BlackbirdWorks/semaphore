package gopherstack

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// refusalSignals is how many refusals the proxy keeps as signals.
const refusalSignals = 16

// DenyProxy is an HTTP proxy in front of the emulator that refuses every request with 403 and an S3 error code while
// it is denying, and forwards every request while it is not: the credentials or the bucket policy changed. A test
// flips it with [DenyProxy.Deny] and [DenyProxy.Allow], so the change happens at a point the test chose.
type DenyProxy struct {
	// refusals gets a signal for each refused request (full: the signal is dropped).
	refusals chan struct{}
	// URL is the endpoint to give to the client in place of the emulator.
	URL    string
	denied atomic.Bool
}

// StartDenyProxy starts a proxy in front of the endpoint that answers with the S3 error code while it denies. It
// starts allowing; the server is closed when the test ends.
func StartDenyProxy(tb testing.TB, target, code string) *DenyProxy {
	tb.Helper()

	upstream, err := url.Parse(target)
	require.NoError(tb, err)

	proxy := &DenyProxy{refusals: make(chan struct{}, refusalSignals)}
	forward := httputil.NewSingleHostReverseProxy(upstream)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if proxy.denied.Load() {
			select {
			case proxy.refusals <- struct{}{}:
			default:
			}

			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)

			_, err2 := w.Write([]byte("<Error><Code>" + code + "</Code><Message>refused</Message></Error>"))
			assert.NoError(tb, err2)

			return
		}

		forward.ServeHTTP(w, r)
	}))
	tb.Cleanup(srv.Close)

	proxy.URL = srv.URL

	return proxy
}

// Deny makes the proxy refuse every request from now on.
func (p *DenyProxy) Deny() { p.denied.Store(true) }

// Allow makes the proxy forward every request from now on.
func (p *DenyProxy) Allow() { p.denied.Store(false) }

// Refusals is signalled for each refused request.
func (p *DenyProxy) Refusals() <-chan struct{} { return p.refusals }
