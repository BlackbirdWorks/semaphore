package relaycore_test

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// cloudWire is a proxy in front of a storage emulator that counts what the relay asks of it: the requests that list,
// the requests that describe one object, and the requests that read one. It sits on the network, so what it counts
// is what left the relay.
type cloudWire struct {
	lists, heads, reads atomic.Int64
	// URL is the address of the proxy.
	URL string
}

func startCloudWire(t *testing.T, target string) *cloudWire {
	t.Helper()

	upstream, err := url.Parse(target)
	require.NoError(t, err)

	wire := &cloudWire{}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Query().Get("comp") == "list", strings.HasSuffix(r.URL.Path, "/o"):
			wire.lists.Add(1)
		case r.Method == http.MethodHead:
			wire.heads.Add(1)
		case r.Method == http.MethodGet:
			wire.reads.Add(1)
		}

		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	wire.URL = srv.URL

	return wire
}
