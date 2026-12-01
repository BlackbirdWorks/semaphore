package httpstore_test

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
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
		{name: "userinfo on the target", from: oHTTPS, to: "https://user:pass@h"},
		{name: "a user name only", from: oHTTPS, to: "https://user@h"},
		{name: "an empty userinfo", from: oHTTPS, to: "https://@h"},
		{name: "userinfo on the upgrade", from: oHTTP, to: "https://user:pass@h"},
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
		{name: "userinfo on the same origin", location: "http://user:pass@%SELF%/c/x"},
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
		ctlPath  = "/ctl/manifest"
		pathRelA = "/rel-a/manifest"
		pathRelB = "/rel-b/manifest"
		direct   = ""

		redirectedKey = "manifest"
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
				if to, _ := target.Load().(string); r.URL.Path == ctlPath && to != direct {
					http.Redirect(w, r, to, http.StatusFound)

					return
				}

				w.Header().Set(headerETag, shared)

				if r.Header.Get("If-None-Match") == shared {
					w.WriteHeader(http.StatusNotModified)

					return
				}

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
