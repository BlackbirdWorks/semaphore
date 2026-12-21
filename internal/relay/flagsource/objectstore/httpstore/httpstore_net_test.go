package httpstore_test

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	headerAuth         = "Authorization"
	bodyPayload        = "payload"
	shortWait          = 40 * time.Millisecond
	msgProtocolVersion = "protocol version"
)

const (
	redirectKeyHeader = "X-Api-Key"
	redirectKeyValue  = "redirect-CANARY-key"
	redirectHost      = "files.example.com"
)

// The origins of the policy table. A row has a base origin ("from") and a target origin ("to"); the base URL is
// from + pathBase and the target is to + pathTarget unless the row names more.
const (
	pathBase   = "/c"
	pathTarget = "/x"
	pathA      = "/a"
	pathB      = "/b"
	pathOut    = "/outside/a"

	oHTTPS       = "https://h"
	oHTTPS443    = "https://h:443"
	oHTTPS8443   = "https://h:8443"
	oHTTP        = "http://h"
	oHTTP80      = "http://h:80"
	oHTTP8080    = "http://h:8080"
	oOther       = "https://other"
	oFiles       = "https://files.example.com"
	oFilesDot    = "https://files.example.com."
	oV6          = "https://[2001:db8::1]"
	oV6Zone      = "https://[fe80::1%25eth0]:8443"
	oV6NoZone    = "https://[fe80::1]:8443"
	oLoopback    = "https://127.0.0.1"
	hostLocal    = "localhost"
	hopOther     = "other"
	pathFirstHop = "/c/a"
)

// pipeServer is an HTTP server on in-memory connections: the store dials it through HTTPStoreConfig.DialContext, so a
// test inside a synctest bubble runs every timer of the store and of the server in fake time.
type pipeServer struct {
	conns chan net.Conn
}

type pipeAddr struct{}

// timeoutGates are the signals between a handler of TestHTTPStore_Timeouts and the test.
type timeoutGates struct {
	// headersFlushed is closed when the handler has sent the headers.
	headersFlushed chan struct{}
	// releaseBody lets the handler send the body.
	releaseBody chan struct{}
}

// pemOf is the certificate of a TLS test server as a CA bundle.
func pemOf(srv *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
}

func startTLS(t *testing.T, handler http.Handler, tune func(*tls.Config)) *httptest.Server {
	t.Helper()

	log := &httpLog{}
	srv := httptest.NewUnstartedServer(logged(log, handler))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS10}

	if tune != nil {
		tune(srv.TLS)
	}

	srv.StartTLS()
	t.Cleanup(srv.Close)

	return srv
}

// redirectTo answers every request with a 302 to the target.
func redirectTo(target string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target, http.StatusFound)
	})
}

// portOf is the port of a test server.
func portOf(t *testing.T, srv *httptest.Server) string {
	t.Helper()

	parsed, err := url.Parse(srv.URL)
	require.NoError(t, err)

	return parsed.Port()
}

// TestHTTPStore_Redirects: a redirect is followed to the same host name, at most the number allowed, and never to a
// lower scheme or to an address with credentials. The headers of the connection reach the host that was configured and
// no other: a redirect to another host is not followed at all, so nothing is sent there.
func TestHTTPStore_Redirects(t *testing.T) {
	t.Parallel()

	t.Run("a redirect to the same host is followed, with the headers, for every redirect status", func(t *testing.T) {
		t.Parallel()

		for _, status := range []int{
			http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect,
			http.StatusPermanentRedirect,
		} {
			srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/old") {
					http.Redirect(w, r, "/c/new", status)

					return
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(bodyPayload))
			}))
			store := storeOn(t, srv.URL+"/c", func(cfg *httpstore.Config) {
				cfg.Headers = map[string]string{headerAuth: secretAuth()}
			})

			obj, err := getHTTP(t.Context(), store, "old", "")

			require.NoError(t, err, status)
			assert.Equal(t, bodyPayload, string(obj.Bytes), status)

			seen := log.all()
			require.Len(t, seen, 2, status)
			assert.Equal(t, "/c/old", seen[0].uri)
			assert.Equal(t, "/c/new", seen[1].uri)
			assert.Equal(
				t,
				secretAuth(),
				seen[1].header.Get(headerAuth),
				"the header goes along with a same host redirect",
			)
		}
	})

	tests := []struct {
		name string
		// hops is the length of the chain of redirects before the answer
		hops    int
		allowed int
		wantOK  bool
	}{
		{name: "as many redirects as allowed", hops: 3, allowed: 3, wantOK: true},
		{name: "one more than allowed", hops: 4, allowed: 3},
		{name: "the default allows three", hops: 3, allowed: -1, wantOK: true},
		{name: "the default refuses a fourth", hops: 4, allowed: -1},
		{name: "none allowed: the first is refused", hops: 1, allowed: 0},
		{name: "none allowed, none needed", hops: 0, allowed: 0, wantOK: true},
		{
			name:    "the most that can be set",
			hops:    storekit.MaxHTTPRedirects,
			allowed: storekit.MaxHTTPRedirects,
			wantOK:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				//nolint:errcheck // test helper parses controlled fixture input
				hop, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/c/hop"))
				if hop < tt.hops {
					http.Redirect(w, r, "/c/hop"+strconv.Itoa(hop+1), http.StatusFound)

					return
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(bodyPayload))
			}))
			store := storeOn(
				t,
				srv.URL+"/c",
				func(cfg *httpstore.Config) { cfg.MaxRedirects = tt.allowed },
			)

			obj, err := getHTTP(t.Context(), store, "hop0", "")

			if tt.wantOK {
				require.NoError(t, err)
				assert.Equal(t, bodyPayload, string(obj.Bytes))

				return
			}

			assertHTTP(t, &httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
			}, &obj, err)
		})
	}

	t.Run("a loop ends at the limit", func(t *testing.T) {
		t.Parallel()

		srv, log := startHTTP(t, redirectTo("/c/loop"))
		store := storeOn(t, srv.URL+"/c", nil)

		obj, err := getHTTP(t.Context(), store, "loop", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
		assert.Equal(t, storekit.DefaultHTTPMaxRedirects+1, log.count())
	})

	t.Run("a redirect to the same host on another port is refused and nothing is sent there", func(t *testing.T) {
		t.Parallel()

		other, otherLog := startHTTP(t, serveBody(bodyPayload))
		srv, _ := startHTTP(t, redirectTo("http://127.0.0.1:"+portOf(t, other)+"/c/x"))
		store := storeOn(t, srv.URL+"/c", func(cfg *httpstore.Config) {
			cfg.Headers = map[string]string{headerAuth: secretAuth()}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
		assert.Zero(t, otherLog.count(), "another port is another service: it receives no header")
	})

	t.Run("a redirect to another host is not followed and nothing is sent there", func(t *testing.T) {
		t.Parallel()

		// "localhost" and "127.0.0.1" are two host names that reach the same machine
		other, otherLog := startHTTP(t, serveBody(bodyPayload))
		srv, _ := startHTTP(t, redirectTo("http://localhost:"+portOf(t, other)+"/c/x"))
		store := storeOn(t, srv.URL+"/c", func(cfg *httpstore.Config) {
			cfg.Headers = map[string]string{headerAuth: secretAuth()}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
		assert.Zero(t, otherLog.count(), "the other host received no request, so no header")
		assert.NotContains(t, err.Error(), "CANARY")
	})

	t.Run("a redirect that adds credentials to the address is refused", func(t *testing.T) {
		t.Parallel()

		srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(
				w,
				r,
				"http://user:"+testsecret.Decode("cmVkaXJlY3QtcGFzcw==")+"@"+r.Host+"/c/x",
				http.StatusFound,
			)
		}))
		store := storeOn(t, srv.URL+"/c", nil)

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
		assert.Equal(t, 1, log.count())
		assert.NotContains(t, err.Error(), "redirect-pass")
	})

	t.Run("https to http on the same host is refused", func(t *testing.T) {
		t.Parallel()

		plain, plainLog := startHTTP(t, serveBody(bodyPayload))
		secure := startTLS(t, redirectTo(plain.URL+"/c/x"), nil)
		store := storeOn(t, secure.URL+"/c", func(cfg *httpstore.Config) {
			cfg.CABundlePEM = pemOf(secure)
			cfg.Headers = map[string]string{headerAuth: secretAuth()}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
		assert.Zero(t, plainLog.count(), "nothing was sent in cleartext")
	})

	t.Run("http to https is followed on port 443 only: a redirect to another port is refused", func(t *testing.T) {
		t.Parallel()

		secure := startTLS(t, serveBody(bodyPayload), nil)
		plain, _ := startHTTP(t, redirectTo("https://127.0.0.1:"+portOf(t, secure)+"/c/x"))
		store := storeOn(t, plain.URL+"/c", func(cfg *httpstore.Config) {
			cfg.CABundlePEM = pemOf(secure)
			cfg.Headers = map[string]string{headerAuth: secretAuth()}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
	})

	t.Run("https to https on another port is refused and nothing is sent there", func(t *testing.T) {
		t.Parallel()

		other := startTLS(t, serveBody(bodyPayload), nil)
		secure := startTLS(t, redirectTo("https://127.0.0.1:"+portOf(t, other)+"/c/x"), nil)
		store := storeOn(t, secure.URL+"/c", func(cfg *httpstore.Config) {
			cfg.CABundlePEM = append(pemOf(secure), pemOf(other)...)
			cfg.Headers = map[string]string{headerAuth: secretAuth()}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: objectstore.ReasonDenied, cause: storekit.ErrHTTPRedirectRefused,
		}, &obj, err)
	})
}

// TestHTTPStore_TLS: the certificate is verified against the system roots and the CA bundle, and the connection
// uses the version the setting asks for, at least TLS 1.2.
func TestHTTPStore_TLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// serve tunes the TLS configuration of the server
		serve func(*tls.Config)
		// mod adjusts the store; the CA bundle of the server is set unless noCA
		mod     func(*httpstore.Config)
		name    string
		host    string
		wantErr string
		noCA    bool
	}{
		{name: "a certificate the bundle trusts", serve: nil},
		{name: "no bundle: an unknown authority", noCA: true, wantErr: "unknown authority"},
		{name: "a certificate for another name", host: hostLocal, wantErr: "not localhost"},
		{
			name:    "TLS 1.3 asked, a TLS 1.2 server",
			serve:   func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 },
			mod:     func(cfg *httpstore.Config) { cfg.MinTLSVersion = tls.VersionTLS13 },
			wantErr: msgProtocolVersion,
		},
		{
			name: "TLS 1.3 asked, a TLS 1.3 server", serve: func(c *tls.Config) { c.MinVersion = tls.VersionTLS13 },
			mod: func(cfg *httpstore.Config) { cfg.MinTLSVersion = tls.VersionTLS13 },
		},
		{
			name: "the default accepts TLS 1.2", serve: func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 },
		},
		{
			name: "the default refuses TLS 1.1", serve: func(c *tls.Config) { c.MaxVersion = tls.VersionTLS11 },
			wantErr: msgProtocolVersion,
		},
		{
			name:    "a minimum below 1.2 does not lower it",
			serve:   func(c *tls.Config) { c.MaxVersion = tls.VersionTLS11 },
			mod:     func(cfg *httpstore.Config) { cfg.MinTLSVersion = tls.VersionTLS10 },
			wantErr: msgProtocolVersion,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := startTLS(t, serveBody(bodyPayload), tt.serve)
			base := srv.URL + "/c"

			if tt.host != "" {
				base = "https://" + tt.host + ":" + portOf(t, srv) + "/c"
			}

			store := storeOn(t, base, func(cfg *httpstore.Config) {
				if !tt.noCA {
					cfg.CABundlePEM = pemOf(srv)
				}

				if tt.mod != nil {
					tt.mod(cfg)
				}
			})

			obj, err := getHTTP(t.Context(), store, "a", "")

			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Equal(t, bodyPayload, string(obj.Bytes))

				return
			}

			assertHTTP(t, &httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true}, &obj, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// holdingListener accepts connections and never answers: the peer waits in its TLS handshake.
func holdingListener(t *testing.T) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var (
		mu    sync.Mutex
		conns []net.Conn
	)

	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)

			mu.Unlock()
		}
	}()

	t.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = lis.Close()

		<-done

		mu.Lock()
		defer mu.Unlock()

		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	})

	return lis.Addr().String()
}

func (p *pipeServer) Accept() (net.Conn, error) {
	conn, ok := <-p.conns
	if !ok {
		return nil, net.ErrClosed
	}

	return conn, nil
}

func (*pipeServer) Close() error { return nil }

func (*pipeServer) Addr() net.Addr { return pipeAddr{} }

func (pipeAddr) Network() string { return "pipe" }

func (pipeAddr) String() string { return "pipe.test:80" }

// dial is the DialContext of the store: the other end of the pipe goes to the server.
func (p *pipeServer) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()

	select {
	case p.conns <- server:
		return client, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("context: %w", ctx.Err())
	}
}

// startPipeServer serves handler on in-memory connections and stops it, with every connection, at cleanup. It must
// run inside a synctest bubble: the goroutines of the server end with it.
func startPipeServer(t *testing.T, handler http.Handler) *pipeServer {
	t.Helper()

	pipe := &pipeServer{conns: make(chan net.Conn)}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Minute}
	done := make(chan struct{})

	go func() {
		defer close(done)

		//nolint:errcheck // listener close stops Serve during teardown
		_ = srv.Serve(pipe)
	}()

	t.Cleanup(func() {
		close(pipe.conns)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = srv.Close()

		<-done
	})

	return pipe
}

// TestHTTPStore_Timeouts: each phase has its own bound, and the whole Get has one. A timeout is a failure to try
// again, and the error names the phase that ran out. The store runs over in-memory connections inside a synctest
// bubble, so every timer is a fake one: the phase is decided by the gates of the handler and by the order of the
// timers, never by how fast a machine is.
func TestHTTPStore_Timeouts(t *testing.T) {
	t.Parallel()

	const (
		errHeaderTimeout  = "timeout awaiting response headers"
		errRequestTimeout = "context deadline exceeded"
	)

	// stall never answers.
	stall := func(_ http.ResponseWriter, r *http.Request, _ *timeoutGates) { <-r.Context().Done() }

	// headersThenStall sends the headers and a part of the body, tells the test, and never finishes the body.
	headersThenStall := func(w http.ResponseWriter, r *http.Request, gates *timeoutGates) {
		w.Header().Set("Content-Length", "1000")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("partial"))
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = http.NewResponseController(w).Flush()

		close(gates.headersFlushed)

		<-r.Context().Done()
	}

	// gatedBody sends the headers, tells the test, and sends the body when the test opens the gate.
	gatedBody := func(w http.ResponseWriter, r *http.Request, gates *timeoutGates) {
		w.Header().Set("Content-Length", strconv.Itoa(len(bodyPayload)))
		w.WriteHeader(http.StatusOK)
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = http.NewResponseController(w).Flush()

		close(gates.headersFlushed)

		select {
		case <-gates.releaseBody:
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(bodyPayload))
		case <-r.Context().Done():
		}
	}

	tests := []struct {
		handler func(http.ResponseWriter, *http.Request, *timeoutGates)
		mod     func(*httpstore.Config)
		name    string
		// wantBody is the object of a read that must succeed; empty means the read must time out
		wantBody string
		// wantErr is the text of the timeout that ends a read that must time out: the timer that fired
		wantErr string
		// wantHeaders says whether the handler sent the headers before the read ended: the phase it ended in. The
		// pipe hands every write to the reader, so a flushed header is a header the store has.
		wantHeaders bool
		// pastHeaderTimeout holds the body back until the header timeout has passed, in fake time
		pastHeaderTimeout time.Duration
	}{
		{
			name: "no response headers in time", handler: stall, wantErr: errHeaderTimeout,
			mod: func(cfg *httpstore.Config) { cfg.HeaderTimeout = shortWait },
		},
		{
			name: "the whole request is bounded while the headers are awaited", handler: stall,
			wantErr: errRequestTimeout,
			mod:     func(cfg *httpstore.Config) { cfg.RequestTimeout = shortWait },
		},
		{
			name: "the whole request is bounded while the body is read", handler: headersThenStall,
			wantErr: errRequestTimeout, wantHeaders: true,
			mod: func(cfg *httpstore.Config) { cfg.RequestTimeout = shortWait },
		},
		{
			name:    "the header timeout does not bound the body: it arrives after it",
			handler: gatedBody,
			mod: func(cfg *httpstore.Config) {
				cfg.HeaderTimeout = shortWait
				cfg.RequestTimeout = time.Minute
			},
			pastHeaderTimeout: 2 * shortWait,
			wantBody:          bodyPayload,
		},
		{
			name:    "the request timeout ends a stalled body after the header timeout",
			handler: headersThenStall,
			mod: func(cfg *httpstore.Config) {
				cfg.HeaderTimeout = shortWait
				cfg.RequestTimeout = 3 * shortWait
			},
			wantErr: errRequestTimeout, wantHeaders: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				gates := &timeoutGates{headersFlushed: make(chan struct{}), releaseBody: make(chan struct{})}
				pipe := startPipeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					tt.handler(w, r, gates)
				}))
				store := storeOn(t, "http://pipe.test/c", func(cfg *httpstore.Config) {
					cfg.AllowCleartext = true
					cfg.DialContext = pipe.dial
					tt.mod(cfg)
				})

				type result struct {
					err error
					obj objectstore.Object
				}

				results := make(chan result, 1)

				go func() {
					obj, err := getHTTP(t.Context(), store, "a", "")
					results <- result{obj: obj, err: err}
				}()

				if tt.pastHeaderTimeout > 0 {
					<-gates.headersFlushed
					// every goroutine is blocked: the fake clock moves past the header timeout, and only then is
					// the body released
					time.Sleep(tt.pastHeaderTimeout)
					close(gates.releaseBody)
				}

				got := <-results

				if tt.wantBody != "" {
					assertHTTP(t, &httpWant{body: tt.wantBody}, &got.obj, got.err)

					return
				}

				want := &httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true}
				assertHTTP(t, want, &got.obj, got.err)

				var timeout interface{ Timeout() bool }

				require.ErrorAs(t, got.err, &timeout)
				assert.True(t, timeout.Timeout(), "the cause is a timeout: %v", got.err)
				assert.Contains(t, got.err.Error(), tt.wantErr, "the timer that fired")

				select {
				case <-gates.headersFlushed:
					assert.True(t, tt.wantHeaders, "the headers had come: the read ended in the body")
				default:
					assert.False(t, tt.wantHeaders, "no headers had come: the read ended awaiting them")
				}
			})
		})
	}

	t.Run("the connect timeout bounds the TLS handshake", func(t *testing.T) {
		t.Parallel()

		store := storeOn(t, "https://"+holdingListener(t)+"/c", func(cfg *httpstore.Config) {
			cfg.ConnectTimeout = shortWait
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true}, &obj, err)

		var timeout interface{ Timeout() bool }

		require.ErrorAs(t, err, &timeout)
		assert.True(t, timeout.Timeout(), "the cause is a timeout: %v", err)
	})

	t.Run("a context that ended is its own error", func(t *testing.T) {
		t.Parallel()

		srv, log := startHTTP(t, serveBody(bodyPayload))
		store := storeOn(t, srv.URL, nil)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		obj, err := getHTTP(ctx, store, "a", "")

		assertHTTP(t, &httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true}, &obj, err)
		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, log.count(), "no request after the context ended")
	})
}

// TestHTTPStore_CredentialsStayOutOfErrors: the headers are sent on every request, and no failure, however it came,
// holds a header value, an address with credentials, or text that the server answered with.
func TestHTTPStore_CredentialsStayOutOfErrors(t *testing.T) {
	t.Parallel()

	echo := func(status int) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// a server that repeats the request in its answer
			http.Error(w, "you sent "+r.Header.Get(headerAuth), status)
		})
	}

	tests := []struct {
		handler http.Handler
		name    string
		key     string
		mod     func(*httpstore.Config)
		tag     string
	}{
		{name: "403", handler: echo(http.StatusForbidden), key: "a"},
		{name: "401", handler: echo(http.StatusUnauthorized), key: "a"},
		{name: "500", handler: echo(http.StatusInternalServerError), key: "a"},
		{name: "429", handler: echo(http.StatusTooManyRequests), key: "a"},
		{name: "400", handler: echo(http.StatusBadRequest), key: "a"},
		{name: "a refused key", handler: echo(http.StatusOK), key: "../a"},
		{
			name: "a redirect to another host", key: "a",
			handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "http://localhost:1/c/x", http.StatusFound)
			}),
		},
		{
			name: "a body that is cut", key: "a",
			handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "100")
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte("you sent " + r.Header.Get(headerAuth)))
			}),
		},
		{
			name: "a server that went away", key: "a", handler: echo(http.StatusOK),
			mod: func(cfg *httpstore.Config) { cfg.BaseURL = "http://127.0.0.1:1/c" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, log := startHTTP(t, tt.handler)
			store := storeOn(t, srv.URL+"/c", func(cfg *httpstore.Config) {
				cfg.Headers = map[string]string{headerAuth: secretAuth(), redirectKeyHeader: "key-CANARY"}

				if tt.mod != nil {
					tt.mod(cfg)
				}
			})

			_, err := getHTTP(t.Context(), store, tt.key, tt.tag)

			require.Error(t, err)

			for _, text := range []string{err.Error(), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
				assert.NotContains(t, text, "CANARY")
				assert.NotContains(t, text, "you sent")
			}

			for _, seen := range log.all() {
				assert.Equal(t, secretAuth(), seen.header.Get(headerAuth), "the header is sent")
				assert.Equal(
					t,
					"key-CANARY",
					seen.header.Get(redirectKeyHeader),
					"every header is sent, under its name",
				)
			}
		})
	}
}

// TestHTTPStore_RequestShape: a GET, no body, the identity encoding, and the user agent of the store.
func TestHTTPStore_RequestShape(t *testing.T) {
	t.Parallel()

	srv, log := startHTTP(t, serveBody(bodyPayload))
	store := storeOn(t, srv.URL, nil)

	_, err := getHTTP(t.Context(), store, "a", "")
	require.NoError(t, err)

	seen := log.all()[0]

	assert.Equal(t, http.MethodGet, seen.method)
	assert.Equal(t, "semaphore-relay", seen.header.Get("User-Agent"))
	assert.Equal(t, []string{encodingIdentity}, seen.header.Values("Accept-Encoding"))
	assert.Empty(t, seen.header.Get("Authorization"), "no header that was not configured")
}

// TestHTTPRedirectPolicy is the truth table of the redirect rule. The principle: the headers and the request never
// reach an origin (scheme, host, port) other than the configured one, except the upgrade from http on port 80 to
// https on port 443 of the same host. A default port written out equals the default.
func TestHTTPRedirectPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from string
		to   string
		// hops are the requests between the first one and the target, in order
		hops         []string
		limit        int
		wantFollowed bool
	}{
		// the same origin, default ports written or not
		{name: "https, same origin", from: oHTTPS, to: oHTTPS, wantFollowed: true},
		{name: "https, default port written on the target", from: oHTTPS, to: oHTTPS443, wantFollowed: true},
		{name: "https, default port written on the base", from: oHTTPS443, to: oHTTPS, wantFollowed: true},
		{name: "http, default port written on the target", from: oHTTP, to: oHTTP80, wantFollowed: true},
		{name: "http, default port written on the base", from: oHTTP80, to: oHTTP, wantFollowed: true},
		{name: "https, same other port", from: oHTTPS8443, to: oHTTPS8443, wantFollowed: true},
		{name: "http, same other port", from: oHTTP8080, to: oHTTP8080, wantFollowed: true},
		// another port
		{name: "https to another port", from: oHTTPS, to: oHTTPS8443},
		{name: "https on 8443 to 443", from: oHTTPS8443, to: oHTTPS},
		{name: "https on 8443 to 443 written", from: oHTTPS8443, to: oHTTPS443},
		{name: "https to port zero", from: oHTTPS, to: "https://h:0"},
		{name: "http to another port", from: oHTTP, to: oHTTP8080},
		{name: "http on 8080 to 80", from: oHTTP8080, to: oHTTP},
		{name: "http on 8080 to 8081", from: oHTTP8080, to: "http://h:8081"},
		{name: "http to port 443", from: oHTTP, to: "http://h:443"},
		// the one upgrade
		{name: "upgrade, default ports", from: oHTTP, to: oHTTPS, wantFollowed: true},
		{name: "upgrade, ports written", from: oHTTP80, to: oHTTPS443, wantFollowed: true},
		{name: "upgrade from 80 written to default 443", from: oHTTP80, to: oHTTPS, wantFollowed: true},
		{name: "upgrade from an http base on another port", from: oHTTP8080, to: oHTTPS},
		{name: "upgrade from another port to 443 written", from: oHTTP8080, to: oHTTPS443},
		{name: "upgrade from 8080 to 8443", from: oHTTP8080, to: oHTTPS8443},
		{name: "upgrade to https on port 80", from: oHTTP, to: "https://h:80"},
		{name: "upgrade to another https port", from: oHTTP, to: oHTTPS8443},
		{name: "upgrade on a loopback base with another port", from: "http://127.0.0.1:9000", to: oLoopback},
		// downgrade
		{name: "https to http", from: oHTTPS, to: oHTTP},
		{name: "https to http on 443", from: oHTTPS, to: "http://h:443"},
		{name: "https on 8443 to http on 8443", from: oHTTPS8443, to: "http://h:8443"},
		// the host
		{name: "host in another case", from: "https://Files.Example.COM", to: oFiles, wantFollowed: true},
		{name: "host in another case, target", from: oFiles, to: "https://FILES.example.com", wantFollowed: true},
		{name: "trailing dot on the target", from: oFiles, to: oFilesDot},
		{name: "trailing dot on the base", from: oFilesDot, to: oFiles},
		{name: "another host", from: oHTTPS, to: oOther},
		{name: "a subdomain", from: "https://example.com", to: oFiles},
		{name: "the parent domain", from: oFiles, to: "https://example.com"},
		{name: "a host that starts with the same name", from: oHTTPS, to: "https://h.evil.example"},
		{name: "an address for the name", from: "https://" + hostLocal, to: oLoopback},
		{name: "another host on the upgrade", from: oHTTP, to: oOther},
		// IPv6
		{name: "ipv6, same", from: oV6, to: oV6, wantFollowed: true},
		{name: "ipv6, default port written", from: oV6, to: oV6 + ":443", wantFollowed: true},
		{name: "ipv6, another port", from: oV6, to: oV6 + ":8443"},
		{name: "ipv6, another address", from: oV6, to: "https://[2001:db8::2]"},
		{name: "ipv6, the same address in another spelling", from: oV6, to: "https://[2001:0db8:0:0:0:0:0:1]"},
		{name: "ipv6, upgrade", from: "http://[2001:db8::1]", to: oV6, wantFollowed: true},
		{name: "ipv6, upgrade from another port", from: "http://[2001:db8::1]:8080", to: oV6},
		{name: "ipv6, same zone", from: oV6Zone, to: oV6Zone, wantFollowed: true},
		{name: "ipv6, a zone added", from: oV6NoZone, to: oV6Zone},
		{name: "ipv6, a zone dropped", from: oV6Zone, to: oV6NoZone},
		{name: "ipv6, another zone", from: oV6Zone, to: "https://[fe80::1%25eth1]:8443"},
		{name: "ipv6 for the mapped ipv4", from: oLoopback, to: "https://[::ffff:127.0.0.1]"},
		// credentials
		{name: "userinfo on the target", from: oHTTPS, to: "https://user:" + testsecret.Decode("cGFzcw==") + "@h"},
		{name: "a user name only", from: oHTTPS, to: "https://user@h"},
		{name: "an empty userinfo", from: oHTTPS, to: "https://@h"},
		{name: "userinfo on the upgrade", from: oHTTP, to: "https://user:" + testsecret.Decode("cGFzcw==") + "@h"},
		{name: "userinfo that names the real host after it", from: oHTTPS, to: "https://h@evil"},
		{name: "userinfo that names the host in front", from: oHTTPS, to: "https://evil@h"},
		// paths: the origin is the boundary, not the prefix
		{name: "a path outside the base prefix", from: oHTTPS, to: oHTTPS + "/other", wantFollowed: true},
		{name: "the root", from: oHTTPS, to: oHTTPS + "/", wantFollowed: true},
		// chains
		{
			name: "a chain where each hop is allowed", from: oHTTPS, to: oHTTPS, limit: 3,
			hops: []string{oHTTPS + pathA, oHTTPS443 + pathB}, wantFollowed: true,
		},
		{
			name: "a hop back to the base after leaving the prefix", from: oHTTPS, to: oHTTPS, limit: 3,
			hops: []string{oHTTPS + pathOut}, wantFollowed: true,
		},
		{
			name: "the upgrade, then the same https origin", from: oHTTP, to: oHTTPS443, limit: 3,
			hops: []string{oHTTPS + pathA}, wantFollowed: true,
		},
		{
			name: "the upgrade, then back to http (the base origin)", from: oHTTP, to: oHTTP, limit: 3,
			hops: []string{oHTTPS + pathA},
		},
		{
			name: "the upgrade, then https on another port", from: oHTTP, to: oHTTPS8443, limit: 3,
			hops: []string{oHTTPS + pathA},
		},
		{
			name: "a chain that leaves on the last hop", from: oHTTPS, to: oOther, limit: 3,
			hops: []string{oHTTPS + pathA, oHTTPS + pathB},
		},
		// the bound
		{name: "no redirect allowed", from: oHTTPS, to: oHTTPS, limit: -1},
		{name: "one redirect allowed, the first", from: oHTTPS, to: oHTTPS, limit: 1, wantFollowed: true},
		{
			name: "one redirect allowed, the second", from: oHTTPS, to: oHTTPS, limit: 1,
			hops: []string{oHTTPS + pathA},
		},
		{
			name: "the third of three", from: oHTTPS, to: oHTTPS, limit: 3,
			hops: []string{oHTTPS + pathA, oHTTPS + pathB}, wantFollowed: true,
		},
		{
			name: "the fourth of three", from: oHTTPS, to: oHTTPS, limit: 3,
			hops: []string{oHTTPS + pathA, oHTTPS + pathB, oHTTPS + "/d"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limit := tt.limit

			switch limit {
			case -1:
				limit = 0
			case 0:
				limit = storekit.MaxHTTPRedirects
			}

			via := []*http.Request{requestTo(t, tt.from+pathBase)}
			for _, hop := range tt.hops {
				via = append(via, requestTo(t, hop))
			}

			err := storekit.HTTPRedirectPolicy(limit)(requestTo(t, tt.to+pathTarget), via)

			if tt.wantFollowed {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
		})
	}
}

func requestTo(t *testing.T, raw string) *http.Request {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, raw, http.NoBody)
	require.NoError(t, err)

	return req
}

// TestHTTPStore_RedirectOrigins runs the rule against real servers on distinct ports: where the request is refused,
// the other origin must be seen not to receive a request, and where it is followed the headers must go along.
func TestHTTPStore_RedirectOrigins(t *testing.T) {
	t.Parallel()

	// the locations use %SELF% and %OTHER% for host:port of the two servers, %SELFPORT% for the port of the first
	// and %NAMEOTHER% for "localhost" on the port of the second. No row is followed to the second server: it must
	// never receive a request.
	tests := []struct {
		name     string
		location string
		// baseHost replaces the host of the configured base URL
		baseHost                string
		wantFollowed            bool
		wantHeadersSeenByTarget bool
	}{
		{name: "a relative path", location: "/c/x", wantFollowed: true, wantHeadersSeenByTarget: true},
		{name: "a relative file name", location: "x", wantFollowed: true, wantHeadersSeenByTarget: true},
		{name: "a path outside the prefix", location: "/outside/x", wantFollowed: true, wantHeadersSeenByTarget: true},
		{
			name:                    "an absolute address of the origin",
			location:                "http://%SELF%/c/x",
			wantFollowed:            true,
			wantHeadersSeenByTarget: true,
		},
		{
			name:                    "scheme-relative, same origin",
			location:                "//%SELF%/c/x",
			wantFollowed:            true,
			wantHeadersSeenByTarget: true,
		},
		{name: "scheme-relative, another port", location: "//%OTHER%/c/x"},
		{name: "scheme-relative, another host", location: "//other.invalid/c/x"},
		{name: "another port of the same host", location: "http://%OTHER%/c/x"},
		{name: "another name for the same machine", location: "http://%NAMEOTHER%/c/x"},
		{name: "userinfo on the same origin", location: "http://user:" + testsecret.Decode("cGFzcw==") + "@%SELF%/c/x"},
		{name: "userinfo that makes the host look like the base", location: "http://%SELF%@%OTHER%/c/x"},
		{
			name: "host in another case", baseHost: hostLocal, location: "http://LOCALHOST:%SELFPORT%/c/x",
			wantFollowed: true, wantHeadersSeenByTarget: true,
		},
		{name: "trailing dot", baseHost: hostLocal, location: "http://" + hostLocal + ".:%SELFPORT%/c/x"},
		{name: "https on the same host", location: "https://%SELF%/c/x"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			other, otherLog := startHTTP(t, serveBody(bodyPayload))
			otherPort := portOf(t, other)

			home, homeLog := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == pathFirstHop {
					_, selfPort, _ := strings.Cut(r.Host, ":")
					location := strings.NewReplacer(
						"%SELFPORT%", selfPort, "%SELF%", r.Host, "%OTHER%", "127.0.0.1:"+otherPort,
						"%NAMEOTHER%", hostLocal+":"+otherPort,
					).Replace(tt.location)
					http.Redirect(w, r, location, http.StatusFound)

					return
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(bodyPayload))
			}))

			base := home.URL + "/c"
			if tt.baseHost != "" {
				base = "http://" + tt.baseHost + ":" + portOf(t, home) + "/c"
			}

			store := storeOn(t, base, func(cfg *httpstore.Config) {
				cfg.Headers = map[string]string{redirectKeyHeader: redirectKeyValue}
			})

			obj, err := getHTTP(t.Context(), store, "a", "")

			if tt.wantFollowed {
				require.NoError(t, err)
				assert.Equal(t, bodyPayload, string(obj.Bytes))
			} else {
				require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
				assert.NotContains(t, err.Error(), redirectKeyValue)
			}

			// the first request carries the header; a second one carries it only where the redirect was followed
			assert.Equal(t, 1+boolToInt(tt.wantHeadersSeenByTarget), keyed(homeLog))
			assert.Zero(t, otherLog.count(), "the other origin received a request")
		})
	}
}

// TestHTTPStore_RedirectChains: every hop is judged against the configured origin, not against the hop before; the
// path may leave the base prefix and come back, and a hop to another origin ends the chain with nothing sent there.
func TestHTTPStore_RedirectChains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// hops are the paths of the chain on the first server; the last one answers. "other" is a hop to the second
		// server.
		hops         []string
		wantFollowed bool
		wantRequests int
	}{
		{
			name:         "each hop on the origin",
			hops:         []string{pathFirstHop, "/c/b", "/c/c"},
			wantFollowed: true,
			wantRequests: 3,
		},
		{
			name:         "out of the prefix and back",
			hops:         []string{pathFirstHop, "/outside/b", "/c/c"},
			wantFollowed: true,
			wantRequests: 3,
		},
		{name: "the chain leaves on the second hop", hops: []string{pathFirstHop, "/c/b", hopOther}, wantRequests: 2},
		{name: "the chain leaves on the first hop", hops: []string{pathFirstHop, hopOther}, wantRequests: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			other, otherLog := startHTTP(t, serveBody(bodyPayload))

			var self string

			home, homeLog := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for i, hop := range tt.hops[:len(tt.hops)-1] {
					if r.URL.Path != hop {
						continue
					}

					next := tt.hops[i+1]
					if next == hopOther {
						next = other.URL + "/c/z"
					} else {
						next = self + next
					}

					http.Redirect(w, r, next, http.StatusFound)

					return
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(bodyPayload))
			}))
			self = home.URL

			store := storeOn(t, home.URL+"/c", func(cfg *httpstore.Config) {
				cfg.Headers = map[string]string{redirectKeyHeader: redirectKeyValue}
			})

			// the key "a" is the first hop
			obj, err := getHTTP(t.Context(), store, "a", "")

			if tt.wantFollowed {
				require.NoError(t, err)
				assert.Equal(t, bodyPayload, string(obj.Bytes))
			} else {
				require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
			}

			assert.Equal(t, tt.wantRequests, keyed(homeLog), "requests with the header on the origin")
			assert.Zero(t, otherLog.count(), "the other origin received a request")
		})
	}
}

// keyed counts the requests of the log that carried the secret header.
func keyed(log *httpLog) int {
	count := 0

	for _, seen := range log.all() {
		if seen.header.Get(redirectKeyHeader) == redirectKeyValue {
			count++
		}
	}

	return count
}

func boolToInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// TestHTTPStore_GetRedirectedValidators: a validator is only good for the address it came from. Two releases on one
// server share an ETag, the key redirects to one of them, and the redirect moves.
func TestHTTPStore_GetRedirectedValidators(t *testing.T) {
	t.Parallel()

	const (
		shared   = `"same"`
		ctlPath  = "/ctl/flagset"
		pathRelA = "/rel-a/flagset"
		pathRelB = "/rel-b/flagset"
		direct   = ""

		redirectedKey = "flagset"
	)

	tests := []struct {
		name string
		// first and then are where the key is served from: a release path, or direct
		first, then string
		// then's targets answer with these bodies
		wantBody        string
		wantNotModified bool
	}{
		{name: "the same release: 304", first: pathRelA, then: pathRelA, wantNotModified: true},
		{name: "direct and unchanged: 304", first: direct, then: direct, wantNotModified: true},
		{
			name: "moved to another release with the same ETag: read again", first: pathRelA, then: pathRelB,
			wantBody: "body of " + pathRelB,
		},
		{
			name: "the redirect was removed: read again", first: pathRelA, then: direct,
			wantBody: "body of " + ctlPath,
		},
		{
			name: "a redirect was added: read again", first: direct, then: pathRelA,
			wantBody: "body of " + pathRelA,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var target atomic.Value

			target.Store(tt.first)

			srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				//nolint:errcheck // optional type assertion in test fake or helper
				if to, _ := target.Load().(string); r.URL.Path == ctlPath && to != direct {
					http.Redirect(w, r, to, http.StatusFound)

					return
				}

				w.Header().Set(headerETag, shared)

				if r.Header.Get("If-None-Match") == shared {
					w.WriteHeader(http.StatusNotModified)

					return
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte("body of " + r.URL.Path))
			}))

			store := storeOn(t, srv.URL+"/ctl", nil)
			ctx := t.Context()

			first, err := store.Get(ctx, objectstore.GetRequest{Key: redirectedKey, Limit: httpLimit})
			require.NoError(t, err)

			target.Store(tt.then)

			before := log.count()
			got, err := store.Get(ctx, objectstore.GetRequest{
				Key: redirectedKey, ETag: first.ETag, Limit: httpLimit,
			})

			if tt.wantNotModified {
				require.ErrorIs(t, err, objectstore.ErrNotModified)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBody, string(got.Bytes))

			// the object was read again, without a condition
			seen := log.all()[before:]
			require.NotEmpty(t, seen)
			assert.Empty(t, seen[len(seen)-1].header.Get("If-None-Match"))

			// the new tag holds for the new address
			_, err = store.Get(ctx, objectstore.GetRequest{Key: redirectedKey, ETag: got.ETag, Limit: httpLimit})
			require.ErrorIs(t, err, objectstore.ErrNotModified)
		})
	}
}

func secretAuth() string {
	return "Bearer " + testsecret.Decode("bmV0LUNBTkFSWS10b2tlbg==")
}
