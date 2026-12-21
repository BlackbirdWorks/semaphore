package httpstore_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
)

const (
	// validatorETag: an ETag that is the digest of the bytes, and If-None-Match.
	validatorETag validators = iota
	// validatorLastModified: no ETag; the modification time of the object, and If-Modified-Since.
	validatorLastModified
	// validatorNone: no validator at all; every request is a full answer.
	validatorNone
)

const (
	httpBasePath       = "/control/"
	headerLastModified = "Last-Modified"
	headerETag         = "ETag"
)

const (
	reasonHTTPNoVersions = "a file over HTTP has no versions"
	reasonLastModified   = "the tag holds the modification time of the object: the same bytes written again " +
		"give another tag"
)

const (
	// markerValue is in the value of a header, markerPath in the base path and in the key of every request.
	markerValue = "MARK-VALUE-1f3c9a"
	markerPath  = "MARK-PATH-7be2d4"
	verbPlus    = "%+v"
	verbSharp   = "%#v"
)

var _ storetest.Backend = (*httpBackend)(nil)

// validators is what a test server sends to let a client ask "has it changed?".
type validators int

type httpEntry struct {
	mtime   time.Time
	content []byte
}

type httpHang struct {
	hang *storetest.Hang
	// body makes the answer start before it stalls
	body bool
}

// httpBackend is an HTTP file server of the tests: objects in memory, the validators of one kind, faults and hangs
// per key. It serves exactly the path the store builds, so a key that is escaped wrongly is a missing object.
type httpBackend struct {
	objects map[string]*httpEntry
	faults  map[string]storetest.Fault
	hangs   map[string]httpHang
	clockAt time.Time
	kind    validators
	mu      sync.Mutex
}

// httpView is what the server knows about a key at the moment of a request.
type httpView struct {
	mtime   time.Time
	hang    httpHang
	content []byte
	fault   storetest.Fault
	found   bool
}

type httpVariant struct {
	name string
	kind validators
}

func newHTTPBackend(kind validators) *httpBackend {
	return &httpBackend{
		objects: map[string]*httpEntry{}, faults: map[string]storetest.Fault{}, hangs: map[string]httpHang{},
		kind: kind, clockAt: clocktest.Instant(),
	}
}

func digestTag(content []byte) string {
	sum := sha256.Sum256(content)

	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// keyOfPath maps a request path back to the key: the segments are unescaped one by one, so an escaped slash stays
// part of a segment.
func keyOfPath(escaped string) (string, bool) {
	rest, found := strings.CutPrefix(escaped, httpBasePath)
	if !found {
		return "", false
	}

	parts := strings.Split(rest, "/")
	for i, part := range parts {
		plain, err := url.PathUnescape(part)
		if err != nil {
			return "", false
		}

		parts[i] = plain
	}

	return strings.Join(parts, "/"), true
}

func (b *httpBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key, found := keyOfPath(r.URL.EscapedPath())
	if !found || r.URL.RawQuery != "" || r.Method != http.MethodGet {
		http.NotFound(w, r)

		return
	}

	view := b.view(key)

	if failWith(w, view.fault) {
		return
	}

	hang := view.hang
	if hang.hang != nil && !hang.body && hang.hang.Block(r.Context()) != nil {
		return
	}

	if !view.found {
		http.NotFound(w, r)

		return
	}

	content := view.content

	if b.notModified(w, r, content, view.mtime) {
		return
	}

	serveContent(w, r, content, hang)
}

// serveContent answers 200 with the content. A body hang stalls the answer half way, after the first half left.
func serveContent(w http.ResponseWriter, r *http.Request, content []byte, hang httpHang) {
	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	w.WriteHeader(http.StatusOK)

	if hang.hang == nil || !hang.body {
		_, err := w.Write(content)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}

		return
	}

	half := len(content) / 2

	_, err := w.Write(content[:half])
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	flusher, canFlush := w.(http.Flusher)
	if canFlush {
		flusher.Flush()
	}

	if hang.hang.Block(r.Context()) != nil {
		return
	}

	_, err = w.Write(content[half:])
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}
}

// failWith answers a fault of the key, and tells whether it did.
func failWith(w http.ResponseWriter, fault storetest.Fault) bool {
	switch fault {
	case storetest.FaultDenied:
		http.Error(w, "denied", http.StatusForbidden)
	case storetest.FaultTransient:
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	case storetest.FaultThrottled:
		w.Header().Set("Retry-After", "30")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	case storetest.FaultNone:
		return false
	}

	return true
}

func (b *httpBackend) Put(key string, content []byte) error {
	b.write(key, content)

	return nil
}

// Overwrite is a rewrite in place: on a real file server it changes the modification time too, unless a tool puts
// it back (see TestHTTPStore_ALastModifiedTagCannotSeeARewriteThatKeepsTheDate).
func (b *httpBackend) Overwrite(key string, content []byte) error {
	b.write(key, content)

	return nil
}

func (b *httpBackend) Delete(key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.objects, key)

	return nil
}

func (b *httpBackend) Fail(key string, fault storetest.Fault) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.faults[key] = fault

	return nil
}

func (b *httpBackend) Hang(key string) (*storetest.Hang, error) { return b.hangOf(key, false), nil }

func (b *httpBackend) HangBody(key string) (*storetest.Hang, error) { return b.hangOf(key, true), nil }

func (*httpBackend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

func (b *httpBackend) view(key string) httpView {
	b.mu.Lock()
	defer b.mu.Unlock()

	out := httpView{fault: b.faults[key], hang: b.hangs[key]}

	if entry := b.objects[key]; entry != nil {
		out.found, out.content, out.mtime = true, append([]byte(nil), entry.content...), entry.mtime
	}

	return out
}

// notModified sets the validator headers of the kind and answers 304 when the request holds the current one.
func (b *httpBackend) notModified(w http.ResponseWriter, r *http.Request, content []byte, mtime time.Time) bool {
	switch b.kind {
	case validatorETag:
		tag := digestTag(content)
		w.Header().Set(headerETag, tag)

		if r.Header.Get("If-None-Match") == tag {
			w.WriteHeader(http.StatusNotModified)

			return true
		}
	case validatorLastModified:
		w.Header().Set(headerLastModified, mtime.UTC().Format(http.TimeFormat))

		since, err := http.ParseTime(r.Header.Get("If-Modified-Since"))
		if err == nil && !mtime.After(since) {
			w.WriteHeader(http.StatusNotModified)

			return true
		}
	case validatorNone:
	}

	return false
}

// write stores the object. A new modification time is a second later than any before: a real write changes it.
func (b *httpBackend) write(key string, content []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.clockAt = b.clockAt.Add(time.Second)
	b.objects[key] = &httpEntry{content: append([]byte(nil), content...), mtime: b.clockAt}
}

func (b *httpBackend) hangOf(key string, body bool) *storetest.Hang {
	b.mu.Lock()
	defer b.mu.Unlock()

	hang := storetest.NewHang()
	b.hangs[key] = httpHang{hang: hang, body: body}

	return hang
}

func httpWaivers(kind validators) storetest.Waivers {
	waivers := storetest.NewWaivers().With(storetest.CapVersions, reasonHTTPNoVersions)

	if kind == validatorLastModified {
		waivers.With(storetest.CapContentAddressedETag, reasonLastModified)
	}

	return waivers
}

func httpFixtureOf(kind validators) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := newHTTPBackend(kind)
		srv := httptest.NewServer(backend)

		store, err := httpstore.New(&httpstore.Config{
			BaseURL: srv.URL + httpBasePath, MaxRedirects: -1,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			DialContext:      nil,
			RoundTripper:     nil,
			Headers:          nil,
			Authorize:        nil,
			Reject:           nil,
			Now:              nil,
			ListingBody:      nil,
			Client:           nil,
			Accept:           "",
			Query:            "",
			DirectoryMedia:   "",
			RemainingHeaders: nil,
			KeySuffix:        "",
			RateLimitPrefix:  "",
			CABundlePEM:      nil,
			ConnectTimeout:   0,
			HeaderTimeout:    0,
			RequestTimeout:   0,
			MaxRetryAfter:    0,
			MinTLSVersion:    0,
			AllowCleartext:   false,
			RateLimitHeaders: false,
			KeyAsSegment:     false,
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: httpWaivers(kind)}
	}
}

// httpVariants are the three kinds of server the suites run against.
func httpVariants() []httpVariant {
	return []httpVariant{
		{name: "http-etag", kind: validatorETag},
		{name: "http-last-modified", kind: validatorLastModified},
		{name: "http-no-validator", kind: validatorNone},
	}
}

func TestConformance_HTTPStore(t *testing.T) {
	t.Parallel()

	for _, variant := range httpVariants() {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, variant.name, httpWaivers(variant.kind), httpFixtureOf(variant.kind))

			wantUnsupported := map[string]string{storetest.CaseVersionID: "versions: " + reasonHTTPNoVersions}
			if variant.kind == validatorLastModified {
				wantUnsupported["etag-is-content-addressed"] = "content-addressed-etag: " + reasonLastModified
			}

			assert.Equal(t, wantUnsupported, report.Unsupported)
			assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
			assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
			assert.Contains(t, report.Ran, storetest.CaseBodyCancel, "a stalled body is cancelled")
			assert.Contains(t, report.Ran, "denied-is-not-retryable")
			assert.Contains(t, report.Ran, "throttled-is-retryable-and-throttled")
		})
	}
}

// TestHTTPStore_ErrorsHoldNoSecret drives every error path of the store with a header value and a path that carry a
// marker. Decision: the header value never appears, in any text; the path (the base path and the key) does not appear
// either, because every error drops the request address (the S3 and file stores name the key in their reader
// messages, but the store errors of the http store carry no address, which is the stricter rule).
func noSecretConfig(headers map[string]string) *httpstore.Config {
	return &httpstore.Config{Headers: headers, MaxRedirects: -1, Tracing: tracing.Providers{
		TracerProvider: nil,
		MeterProvider:  nil,
		Propagator:     nil,
	},
		DialContext:      nil,
		RoundTripper:     nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Client:           nil,
		BaseURL:          "",
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		CABundlePEM:      nil,
		ConnectTimeout:   0,
		HeaderTimeout:    0,
		RequestTimeout:   0,
		MaxRetryAfter:    0,
		MinTLSVersion:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false}
}

func TestHTTPStore_ErrorsHoldNoSecret(t *testing.T) {
	t.Parallel()

	secret := map[string]string{headerAuth: "Bearer " + markerValue, redirectKeyHeader: markerValue}
	path := "/" + markerPath

	tests := []struct {
		// setup returns the base URL and adjusts the setting
		setup   func(t *testing.T, cfg *httpstore.Config) string
		name    string
		key     string
		limit   int64
		wantErr bool
	}{
		{
			name: "a name that does not resolve",
			setup: func(_ *testing.T, cfg *httpstore.Config) string {
				cfg.AllowCleartext = true

				return "http://no-such-host.invalid" + path
			},
		},
		{
			name: "a server that ends every connection at once",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				return "http://" + cutoff.Address(t) + path
			},
		},
		{
			name: "a certificate the client does not trust",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				return startTLS(t, serveBody(bodyPayload), nil).URL + path
			},
		},
		{
			name: "a handshake that never ends",
			setup: func(t *testing.T, cfg *httpstore.Config) string {
				t.Helper()

				cfg.ConnectTimeout = shortWait

				return "https://" + holdingListener(t) + path
			},
		},
		{
			name: "a redirect to another host",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, redirectTo("http://localhost:1"+path+"/x"))

				return srv.URL + path
			},
		},
		{
			name: "a redirect that adds credentials",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "http://u:"+markerValue+"@"+r.Host+path+"/x", http.StatusFound)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a status the store does not map",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "teapot", http.StatusTeapot)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a refusal by the server",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "no", http.StatusForbidden)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a server error",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Retry-After", "1")
					http.Error(w, "down", http.StatusServiceUnavailable)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a body above the limit",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, serveBody(strings.Repeat("x", 100)))

				return srv.URL + path
			},
			limit: 10,
		},
		{
			name: "a body that is not delimited",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				return rawServer(t, "HTTP/1.0 200 OK\r\n\r\nabc") + path
			},
		},
		{
			name: "a content encoding",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Encoding", "gzip")

					_, err := w.Write([]byte(bodyPayload))
					assert.NoError(t, err)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a key that is refused",
			setup: func(t *testing.T, _ *httpstore.Config) string {
				t.Helper()

				srv, _ := startHTTP(t, serveBody(bodyPayload))

				return srv.URL + path
			},
			key: "../" + markerPath,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := noSecretConfig(secret)
			cfg.BaseURL = tt.setup(t, cfg)

			store, err := httpstore.New(cfg)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			key := tt.key
			if key == "" {
				key = markerPath + "/a"
			}

			limit := tt.limit
			if limit == 0 {
				limit = httpLimit
			}

			_, err = store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: limit})
			require.Error(t, err)

			var logged bytes.Buffer

			slog.New(slog.NewJSONHandler(&logged, nil)).LogAttrs(
				t.Context(), slog.LevelWarn, "get failed", slog.Any("err", err), slog.Any("store", store),
			)

			var loggedCfg bytes.Buffer

			slog.New(slog.NewJSONHandler(&loggedCfg, nil)).LogAttrs(
				t.Context(), slog.LevelInfo, "setting", slog.Any("cfg", cfg),
			)

			encoded, jsonErr := json.Marshal(cfg.Headers, jsonkit.Wire())
			require.NoError(t, jsonErr)

			for name, out := range map[string]string{
				"Error":   err.Error(),
				verbPlus:  fmt.Sprintf(verbPlus, err),
				verbSharp: fmt.Sprintf(verbSharp, err),
				"joined":  fmt.Errorf("wrapped: %w", err).Error(),
				"slog":    logged.String(),
			} {
				assert.NotContains(t, out, markerValue, name)
				assert.NotContains(t, out, markerPath, name)
			}

			// the setting and the store print the base URL they were given (the operator's own text), never a value
			for name, out := range map[string]string{
				"store":   fmt.Sprintf("%v "+verbPlus+" %s", store, store, store),
				"cfg":     fmt.Sprintf("%v "+verbPlus+" "+verbSharp, cfg.Headers, *cfg, cfg.Headers),
				"json":    string(encoded),
				"slogcfg": loggedCfg.String(),
			} {
				assert.NotContains(t, out, markerValue, name)
			}
		})
	}
}

// TestHTTPStore_RefusedHeaderHoldsNoValue: a header the store refuses is named, and its value is not.
func TestHTTPStore_RefusedHeaderHoldsNoValue(t *testing.T) {
	t.Parallel()

	for name, headers := range map[string]map[string]string{
		"a control character in the value": {headerAuth: "Bearer " + markerValue + "\r\nX-Evil: 1"},
		"a value for a reserved header":    {"Host": markerValue},
		"two spellings of one name":        {"x-api-key": markerValue, "X-Api-Key": markerValue},
		"a name that is not a token":       {"Bad Name": markerValue},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := httpstore.New(&httpstore.Config{
				BaseURL: "https://example.test/" + markerPath, Headers: headers,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				DialContext:      nil,
				RoundTripper:     nil,
				Authorize:        nil,
				Reject:           nil,
				Now:              nil,
				ListingBody:      nil,
				Client:           nil,
				Accept:           "",
				Query:            "",
				DirectoryMedia:   "",
				RemainingHeaders: nil,
				KeySuffix:        "",
				RateLimitPrefix:  "",
				CABundlePEM:      nil,
				ConnectTimeout:   0,
				HeaderTimeout:    0,
				RequestTimeout:   0,
				MaxRetryAfter:    0,
				MaxRedirects:     0,
				MinTLSVersion:    0,
				AllowCleartext:   false,
				RateLimitHeaders: false,
				KeyAsSegment:     false,
			})

			require.ErrorIs(t, err, storekit.ErrHTTPHeader)

			for _, out := range []string{err.Error(), fmt.Sprintf(verbPlus, err), fmt.Sprintf(verbSharp, err)} {
				assert.NotContains(t, out, markerValue)
			}
		})
	}
}
