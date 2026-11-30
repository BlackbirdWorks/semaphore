package manifestreader_test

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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	secretAuth         = "Bearer net-CANARY-token"
	headerAuth         = "Authorization"
	bodyPayload        = "payload"
	shortWait          = 40 * time.Millisecond
	msgProtocolVersion = "protocol version"
)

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

				_, _ = w.Write([]byte(bodyPayload))
			}))
			store := storeOn(t, srv.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
				cfg.Headers = map[string]string{headerAuth: secretAuth}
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
				secretAuth,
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
			hops:    manifestreader.MaxHTTPRedirects,
			allowed: manifestreader.MaxHTTPRedirects,
			wantOK:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hop, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/c/hop"))
				if hop < tt.hops {
					http.Redirect(w, r, "/c/hop"+strconv.Itoa(hop+1), http.StatusFound)

					return
				}

				_, _ = w.Write([]byte(bodyPayload))
			}))
			store := storeOn(
				t,
				srv.URL+"/c",
				func(cfg *manifestreader.HTTPStoreConfig) { cfg.MaxRedirects = tt.allowed },
			)

			obj, err := getHTTP(t.Context(), store, "hop0", "")

			if tt.wantOK {
				require.NoError(t, err)
				assert.Equal(t, bodyPayload, string(obj.Bytes))

				return
			}

			assertHTTP(t, &httpWant{
				fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
			}, obj, err)
		})
	}

	t.Run("a loop ends at the limit", func(t *testing.T) {
		t.Parallel()

		srv, log := startHTTP(t, redirectTo("/c/loop"))
		store := storeOn(t, srv.URL+"/c", nil)

		obj, err := getHTTP(t.Context(), store, "loop", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
		assert.Equal(t, manifestreader.DefaultHTTPMaxRedirects+1, log.count())
	})

	t.Run("a redirect to the same host on another port is refused and nothing is sent there", func(t *testing.T) {
		t.Parallel()

		other, otherLog := startHTTP(t, serveBody(bodyPayload))
		srv, _ := startHTTP(t, redirectTo("http://127.0.0.1:"+portOf(t, other)+"/c/x"))
		store := storeOn(t, srv.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
			cfg.Headers = map[string]string{headerAuth: secretAuth}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
		assert.Zero(t, otherLog.count(), "another port is another service: it receives no header")
	})

	t.Run("a redirect to another host is not followed and nothing is sent there", func(t *testing.T) {
		t.Parallel()

		// "localhost" and "127.0.0.1" are two host names that reach the same machine
		other, otherLog := startHTTP(t, serveBody(bodyPayload))
		srv, _ := startHTTP(t, redirectTo("http://localhost:"+portOf(t, other)+"/c/x"))
		store := storeOn(t, srv.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
			cfg.Headers = map[string]string{headerAuth: secretAuth}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
		assert.Zero(t, otherLog.count(), "the other host received no request, so no header")
		assert.NotContains(t, err.Error(), "CANARY")
	})

	t.Run("a redirect that adds credentials to the address is refused", func(t *testing.T) {
		t.Parallel()

		srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://user:redirect-pass@"+r.Host+"/c/x", http.StatusFound)
		}))
		store := storeOn(t, srv.URL+"/c", nil)

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
		assert.Equal(t, 1, log.count())
		assert.NotContains(t, err.Error(), "redirect-pass")
	})

	t.Run("https to http on the same host is refused", func(t *testing.T) {
		t.Parallel()

		plain, plainLog := startHTTP(t, serveBody(bodyPayload))
		secure := startTLS(t, redirectTo(plain.URL+"/c/x"), nil)
		store := storeOn(t, secure.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
			cfg.CABundlePEM = pemOf(secure)
			cfg.Headers = map[string]string{headerAuth: secretAuth}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
		assert.Zero(t, plainLog.count(), "nothing was sent in cleartext")
	})

	t.Run("http to https is followed on port 443 only: a redirect to another port is refused", func(t *testing.T) {
		t.Parallel()

		secure := startTLS(t, serveBody(bodyPayload), nil)
		plain, _ := startHTTP(t, redirectTo("https://127.0.0.1:"+portOf(t, secure)+"/c/x"))
		store := storeOn(t, plain.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
			cfg.CABundlePEM = pemOf(secure)
			cfg.Headers = map[string]string{headerAuth: secretAuth}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
	})

	t.Run("https to https on another port is refused and nothing is sent there", func(t *testing.T) {
		t.Parallel()

		other := startTLS(t, serveBody(bodyPayload), nil)
		secure := startTLS(t, redirectTo("https://127.0.0.1:"+portOf(t, other)+"/c/x"), nil)
		store := storeOn(t, secure.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
			cfg.CABundlePEM = append(pemOf(secure), pemOf(other)...)
			cfg.Headers = map[string]string{headerAuth: secretAuth}
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{
			fetchError: true, reason: manifestreader.ReasonDenied, cause: manifestreader.ErrHTTPRedirectRefused,
		}, obj, err)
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
		mod     func(*manifestreader.HTTPStoreConfig)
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
			mod:     func(cfg *manifestreader.HTTPStoreConfig) { cfg.MinTLSVersion = tls.VersionTLS13 },
			wantErr: msgProtocolVersion,
		},
		{
			name: "TLS 1.3 asked, a TLS 1.3 server", serve: func(c *tls.Config) { c.MinVersion = tls.VersionTLS13 },
			mod: func(cfg *manifestreader.HTTPStoreConfig) { cfg.MinTLSVersion = tls.VersionTLS13 },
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
			mod:     func(cfg *manifestreader.HTTPStoreConfig) { cfg.MinTLSVersion = tls.VersionTLS10 },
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

			store := storeOn(t, base, func(cfg *manifestreader.HTTPStoreConfig) {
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

			assertHTTP(t, &httpWant{fetchError: true, reason: manifestreader.ReasonError, retryable: true}, obj, err)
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
		_ = lis.Close()

		<-done

		mu.Lock()
		defer mu.Unlock()

		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	return lis.Addr().String()
}

// pipeServer is an HTTP server on in-memory connections: the store dials it through HTTPStoreConfig.DialContext, so a
// test inside a synctest bubble runs every timer of the store and of the server in fake time.
type pipeServer struct {
	conns chan net.Conn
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

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }

func (pipeAddr) String() string { return "pipe.test:80" }

// dial is the DialContext of the store: the other end of the pipe goes to the server.
func (p *pipeServer) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()

	select {
	case p.conns <- server:
		return client, nil
	case <-ctx.Done():
		return nil, ctx.Err()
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

		_ = srv.Serve(pipe)
	}()

	t.Cleanup(func() {
		close(pipe.conns)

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
		_, _ = w.Write([]byte("partial"))
		_ = http.NewResponseController(w).Flush()

		close(gates.headersFlushed)

		<-r.Context().Done()
	}

	// gatedBody sends the headers, tells the test, and sends the body when the test opens the gate.
	gatedBody := func(w http.ResponseWriter, r *http.Request, gates *timeoutGates) {
		w.Header().Set("Content-Length", strconv.Itoa(len(bodyPayload)))
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()

		close(gates.headersFlushed)

		select {
		case <-gates.releaseBody:
			_, _ = w.Write([]byte(bodyPayload))
		case <-r.Context().Done():
		}
	}

	tests := []struct {
		handler func(http.ResponseWriter, *http.Request, *timeoutGates)
		mod     func(*manifestreader.HTTPStoreConfig)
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
			mod: func(cfg *manifestreader.HTTPStoreConfig) { cfg.HeaderTimeout = shortWait },
		},
		{
			name: "the whole request is bounded while the headers are awaited", handler: stall,
			wantErr: errRequestTimeout,
			mod:     func(cfg *manifestreader.HTTPStoreConfig) { cfg.RequestTimeout = shortWait },
		},
		{
			name: "the whole request is bounded while the body is read", handler: headersThenStall,
			wantErr: errRequestTimeout, wantHeaders: true,
			mod: func(cfg *manifestreader.HTTPStoreConfig) { cfg.RequestTimeout = shortWait },
		},
		{
			name:    "the header timeout does not bound the body: it arrives after it",
			handler: gatedBody,
			mod: func(cfg *manifestreader.HTTPStoreConfig) {
				cfg.HeaderTimeout = shortWait
				cfg.RequestTimeout = time.Minute
			},
			pastHeaderTimeout: 2 * shortWait,
			wantBody:          bodyPayload,
		},
		{
			name:    "the request timeout ends a stalled body after the header timeout",
			handler: headersThenStall,
			mod: func(cfg *manifestreader.HTTPStoreConfig) {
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
				store := storeOn(t, "http://pipe.test/c", func(cfg *manifestreader.HTTPStoreConfig) {
					cfg.AllowCleartext = true
					cfg.DialContext = pipe.dial
					tt.mod(cfg)
				})

				type result struct {
					err error
					obj manifestreader.Object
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
					assertHTTP(t, &httpWant{body: tt.wantBody}, got.obj, got.err)

					return
				}

				want := &httpWant{fetchError: true, reason: manifestreader.ReasonError, retryable: true}
				assertHTTP(t, want, got.obj, got.err)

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

		store := storeOn(t, "https://"+holdingListener(t)+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
			cfg.ConnectTimeout = shortWait
		})

		obj, err := getHTTP(t.Context(), store, "a", "")

		assertHTTP(t, &httpWant{fetchError: true, reason: manifestreader.ReasonError, retryable: true}, obj, err)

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

		assertHTTP(t, &httpWant{fetchError: true, reason: manifestreader.ReasonError, retryable: true}, obj, err)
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
		mod     func(*manifestreader.HTTPStoreConfig)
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
				_, _ = w.Write([]byte("you sent " + r.Header.Get(headerAuth)))
			}),
		},
		{
			name: "a server that went away", key: "a", handler: echo(http.StatusOK),
			mod: func(cfg *manifestreader.HTTPStoreConfig) { cfg.BaseURL = "http://127.0.0.1:1/c" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, log := startHTTP(t, tt.handler)
			store := storeOn(t, srv.URL+"/c", func(cfg *manifestreader.HTTPStoreConfig) {
				cfg.Headers = map[string]string{headerAuth: secretAuth, redirectKeyHeader: "key-CANARY"}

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
				assert.Equal(t, secretAuth, seen.header.Get(headerAuth), "the header is sent")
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
	assert.Equal(t, "semaphore-manifestreader", seen.header.Get("User-Agent"))
	assert.Equal(t, []string{encodingIdentity}, seen.header.Values("Accept-Encoding"))
	assert.Empty(t, seen.header.Get("Authorization"), "no header that was not configured")
}

// timeoutGates are the signals between a handler of TestHTTPStore_Timeouts and the test.
type timeoutGates struct {
	// headersFlushed is closed when the handler has sent the headers.
	headersFlushed chan struct{}
	// releaseBody lets the handler send the body.
	releaseBody chan struct{}
}
