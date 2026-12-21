package httpstore_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// reply is what the server answers to a request of a validator case.
type reply struct {
	headers map[string]string
	body    string
	status  int
}

// validatorCase is a row of the tables of the validators: the tag the reader holds, the answer of the server, and
// what the store must send and return.
type validatorCase struct {
	name string
	// held is the tag the reader holds
	held  string
	reply reply
	// wantIfNoneMatch and wantIfModifiedSince are the headers of the request
	wantIfNoneMatch, wantIfModifiedSince string
	wantTag                              string
	want                                 httpWant
}

// deadlineProbe is a transport that records the deadline of the context of each request that goes through it.
type deadlineProbe struct {
	next      http.RoundTripper
	deadlines chan time.Time
}

func serveBody(body string) http.Handler {
	//nolint:errcheck // best-effort write in test handler or fake
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) })
}

// TestHTTPStore_KeyBecomesPath: every element of the key is one path segment, escaped. A character that is a
// delimiter in a URL (percent, question mark, hash, semicolon) is data in a key, and the request reaches the base
// path and nothing else: no query, no fragment, no other host.
func TestHTTPStore_KeyBecomesPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		basePath string
		key      string
		wantURI  string
	}{
		{
			name:     "a plain key",
			basePath: "/control",
			key:      "flagsets/stable.yaml",
			wantURI:  "/control/flagsets/stable.yaml",
		},
		{name: "a trailing slash on the base", basePath: "/control/", key: "a.json", wantURI: "/control/a.json"},
		{name: "no base path", basePath: "", key: "a/b.json", wantURI: "/a/b.json"},
		{name: "a nested base", basePath: "/a/b/c", key: "x", wantURI: "/a/b/c/x"},
		{name: "a base with an escaped character", basePath: "/my%20dir", key: "x", wantURI: "/my%20dir/x"},
		{name: "a space", basePath: "/c", key: "with space.json", wantURI: "/c/with%20space.json"},
		{name: "a question mark is data", basePath: "/c", key: "what?.json", wantURI: "/c/what%3F.json"},
		{name: "a query injection", basePath: "/c", key: "a.json?token=x", wantURI: "/c/a.json%3Ftoken=x"},
		{name: "a hash is data", basePath: "/c", key: "hash#tag.json", wantURI: "/c/hash%23tag.json"},
		{name: "a fragment injection", basePath: "/c", key: "a.json#frag", wantURI: "/c/a.json%23frag"},
		{name: "a percent is data", basePath: "/c", key: "percent%.json", wantURI: "/c/percent%25.json"},
		{name: "an encoded slash is data", basePath: "/c", key: "p%2Fx", wantURI: "/c/p%252Fx"},
		{
			name:     "an encoded parent element is data",
			basePath: "/c",
			key:      "%2e%2e/secret",
			wantURI:  "/c/%252e%252e/secret",
		},
		{name: "a semicolon and a plus", basePath: "/c", key: "a;b+c=d&e", wantURI: "/c/a%3Bb+c=d&e"},
		{
			name:     "a colon in the first element",
			basePath: "/c",
			key:      "http:/evil.example/x",
			wantURI:  "/c/http:/evil.example/x",
		},
		{name: "an authority look-alike", basePath: "/c", key: "@evil.example/x", wantURI: "/c/@evil.example/x"},
		{name: "a non ASCII name", basePath: "/c", key: "ünï/é.json", wantURI: "/c/%C3%BCn%C3%AF/%C3%A9.json"},
		{name: "a leading dot name", basePath: "/c", key: ".hidden", wantURI: "/c/.hidden"},
		{name: "dots inside a name", basePath: "/c", key: "dots..in..name", wantURI: "/c/dots..in..name"},
		{
			name:     "a key of the longest length",
			basePath: "/c",
			key:      strings.Repeat("k", httpstore.MaxHTTPKeyBytes),
			wantURI:  "/c/" + strings.Repeat("k", httpstore.MaxHTTPKeyBytes),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, log := startHTTP(t, serveBody("ok"))
			store := storeOn(t, srv.URL+tt.basePath, nil)

			obj, err := getHTTP(t.Context(), store, tt.key, "")
			require.NoError(t, err)
			assert.Equal(t, "ok", string(obj.Bytes))

			seen := log.all()
			require.Len(t, seen, 1)
			assert.Equal(t, tt.wantURI, seen[0].uri, "the request line: no query, no fragment, the base path first")
		})
	}
}

// TestHTTPStore_RefusedKeysNeverReachTheServer: a key that could name a place outside the base path is refused before
// any request: denied, not retryable.
func TestHTTPStore_RefusedKeysNeverReachTheServer(t *testing.T) {
	t.Parallel()

	keys := map[string]string{
		"an empty key":             "",
		"dot":                      ".",
		"two dots":                 "..",
		"parent":                   "../outside",
		"parent inside":            "a/../../outside",
		"parent that stays inside": keyParentInside,
		"current directory":        "./a",
		"current directory inside": "a/./b",
		"absolute":                 "/etc/passwd",
		"absolute URL":             "//evil.example/x",
		"double slash":             "a//b",
		"trailing slash":           "a/",
		"backslash":                keyBackslash,
		"NUL":                      "a\x00b",
		"too long":                 strings.Repeat("k", httpstore.MaxHTTPKeyBytes+1),
	}

	for name, key := range keys {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv, log := startHTTP(t, serveBody("never"))
			store := storeOn(t, srv.URL+"/c", nil)

			obj, err := getHTTP(t.Context(), store, key, "")

			assertHTTP(t, &httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPKeyRefused,
			}, &obj, err)
			assert.Zero(t, log.count(), "no request was sent")
			assert.False(t, httpstore.ValidHTTPKey(key))
		})
	}
}

func TestHTTPStore_VersionIDIsNotFound(t *testing.T) {
	t.Parallel()

	srv, log := startHTTP(t, serveBody("x"))
	store := storeOn(t, srv.URL, nil)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "a", VersionID: "v1", Limit: httpLimit})

	assertHTTP(t, &httpWant{notFound: true}, &obj, err)
	assert.Zero(t, log.count(), "no request for a version: a file has none")
}

// TestHTTPStore_StatusMapping: the answer of the server is one result of the seam.
func TestHTTPStore_StatusMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header http.Header
		name   string
		tag    string
		want   httpWant
		status int
	}{
		{name: "200", status: http.StatusOK, want: httpWant{body: "payload"}},
		{
			name: "304 to a conditional request", status: http.StatusNotModified, tag: "etag:\"v1\"",
			want: httpWant{notModified: true},
		},
		{
			name: "304 to an unconditional request is an error", status: http.StatusNotModified,
			want: httpWant{fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus},
		},
		{name: "404 is missing", status: http.StatusNotFound, want: httpWant{notFound: true}},
		{name: "410 is missing", status: http.StatusGone, want: httpWant{notFound: true}},
		{
			name: "401 is an auth error", status: http.StatusUnauthorized,
			want: httpWant{fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPAuth},
		},
		{
			name: "403 is an auth error", status: http.StatusForbidden,
			want: httpWant{fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPAuth},
		},
		{
			name: "429 is throttled and retryable", status: http.StatusTooManyRequests,
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonError, retryable: true, throttled: true,
				cause: httpstore.ErrHTTPStatus,
			},
		},
		{
			name:   "408 is retryable",
			status: http.StatusRequestTimeout,
			want: httpWant{
				fetchError: true,
				reason:     objectstore.ReasonError,
				retryable:  true,
				cause:      httpstore.ErrHTTPStatus,
			},
		},
		{
			name:   "500 is retryable",
			status: http.StatusInternalServerError,
			want: httpWant{
				fetchError: true,
				reason:     objectstore.ReasonError,
				retryable:  true,
				cause:      httpstore.ErrHTTPStatus,
			},
		},
		{
			name:   "503 is retryable",
			status: http.StatusServiceUnavailable,
			want: httpWant{
				fetchError: true,
				reason:     objectstore.ReasonError,
				retryable:  true,
				cause:      httpstore.ErrHTTPStatus,
			},
		},
		{
			name:   "599 is retryable",
			status: 599,
			want: httpWant{
				fetchError: true,
				reason:     objectstore.ReasonError,
				retryable:  true,
				cause:      httpstore.ErrHTTPStatus,
			},
		},
		{
			name: "400 is an error that does not pass", status: http.StatusBadRequest,
			want: httpWant{fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPStatus},
		},
		{
			name: "405 is an error that does not pass", status: http.StatusMethodNotAllowed,
			want: httpWant{fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPStatus},
		},
		{
			name: "416 is an error that does not pass", status: http.StatusRequestedRangeNotSatisfiable,
			want: httpWant{fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPStatus},
		},
		{
			name: "204 is not the object", status: http.StatusNoContent,
			want: httpWant{fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus},
		},
		{
			name: "206 is not the object", status: http.StatusPartialContent,
			want: httpWant{fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus},
		},
		{
			name: "a redirect without a place to go", status: http.StatusFound,
			want: httpWant{fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus},
		},
		{
			name: "a 404 with a Retry-After is only missing", status: http.StatusNotFound,
			header: http.Header{headerRetryAfter: {"60"}}, want: httpWant{notFound: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				maps.Copy(w.Header(), tt.header)

				w.WriteHeader(tt.status)

				if tt.status == http.StatusOK {
					//nolint:errcheck // best-effort write in test handler or fake
					_, _ = w.Write([]byte("payload"))
				}
			}))
			store := storeOn(t, srv.URL, nil)

			obj, err := getHTTP(t.Context(), store, "a", tt.tag)

			assertHTTP(t, &tt.want, &obj, err)
		})
	}
}

// TestHTTPStore_RetryAfter: a 429 or a 5xx passes on the wait the server asks for, in seconds or as a date, at most
// the bound, never negative. A value that is neither is no wait.
func TestHTTPStore_RetryAfter(t *testing.T) {
	t.Parallel()

	now := clock.Now()
	date := func(d time.Duration) string { return now.Add(d).UTC().Format(http.TimeFormat) }

	tests := []struct {
		name       string
		value      string
		bound      time.Duration
		wantWait   time.Duration
		status     int
		wantThrott bool
	}{
		{name: "seconds on a 429", status: 429, value: "7", wantWait: 7 * time.Second, wantThrott: true},
		{name: "seconds on a 503", status: 503, value: "42", wantWait: 42 * time.Second},
		{name: "seconds on a 500", status: 500, value: " 5 ", wantWait: 5 * time.Second},
		{name: "zero", status: 429, value: "0", wantWait: 0, wantThrott: true},
		{name: "negative", status: 503, value: "-30", wantWait: 0},
		{
			name:       "above the default bound",
			status:     429,
			value:      "86400",
			wantWait:   storekit.MaxHTTPRetryAfter,
			wantThrott: true,
		},
		{name: "a huge number", status: 503, value: "9223372036854775807", wantWait: storekit.MaxHTTPRetryAfter},
		{
			name: "a number that does not fit is the longest wait", status: 503, value: "99999999999999999999999",
			wantWait: storekit.MaxHTTPRetryAfter,
		},
		{name: "a negative number that does not fit", status: 503, value: "-99999999999999999999999", wantWait: 0},
		{
			name:     "above a configured bound",
			status:   503,
			value:    "120",
			bound:    10 * time.Second,
			wantWait: 10 * time.Second,
		},
		{name: "below a configured bound", status: 503, value: "3", bound: 10 * time.Second, wantWait: 3 * time.Second},
		{name: "a date in the future", status: 503, value: date(90 * time.Second), wantWait: 90 * time.Second},
		{name: "a date in the past", status: 429, value: date(-time.Hour), wantWait: 0, wantThrott: true},
		{
			name:     "a date beyond the bound",
			status:   503,
			value:    date(48 * time.Hour),
			wantWait: storekit.MaxHTTPRetryAfter,
		},
		{name: "text", status: 503, value: valueSoon, wantWait: 0},
		{name: "none", status: 503, value: "", wantWait: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.value != "" {
					w.Header().Set(headerRetryAfter, tt.value)
				}

				w.WriteHeader(tt.status)
			}))
			store := storeOn(t, srv.URL, func(cfg *httpstore.Config) { cfg.MaxRetryAfter = tt.bound })

			obj, err := getHTTP(t.Context(), store, "a", "")

			assertHTTP(t, &httpWant{
				fetchError: true, reason: objectstore.ReasonError, retryable: true, throttled: tt.wantThrott,
				retryAfter: tt.wantWait, cause: httpstore.ErrHTTPStatus,
			}, &obj, err)
		})
	}
}

// TestHTTPStore_Body: the body is bounded by the limit, however its length is announced, and a body that ends before
// its announced length is a failure to try again, never an object.
func TestHTTPStore_Body(t *testing.T) {
	t.Parallel()

	chunked := func(body string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(body[:len(body)/2]))

			// no Content-Length: the answer is chunked
			flusher, canFlush := w.(http.Flusher)
			if canFlush {
				flusher.Flush()
			}

			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(body[len(body)/2:]))
		})
	}

	short := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "20")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("only ten b"))
	})

	tests := []struct {
		handler http.Handler
		name    string
		want    httpWant
		limit   int64
	}{
		{
			name:    "an announced length at the limit",
			handler: serveBody("0123456789"),
			limit:   10,
			want:    httpWant{body: "0123456789"},
		},
		{
			name:    "an announced length over the limit",
			handler: serveBody("0123456789"),
			limit:   9,
			want:    httpWant{tooLarge: true},
		},
		{
			name:    "a chunked body at the limit",
			handler: chunked("0123456789"),
			limit:   10,
			want:    httpWant{body: "0123456789"},
		},
		{
			name:    "a chunked body over the limit",
			handler: chunked("0123456789"),
			limit:   9,
			want:    httpWant{tooLarge: true},
		},
		{name: "an empty body", handler: serveBody(""), limit: 10, want: httpWant{body: ""}},
		{name: "an empty body and a limit of zero", handler: serveBody(""), limit: 0, want: httpWant{body: ""}},
		{name: "a body and a limit of zero", handler: serveBody("x"), limit: 0, want: httpWant{tooLarge: true}},
		{name: "a negative limit is zero", handler: serveBody("x"), limit: -5, want: httpWant{tooLarge: true}},
		{
			name: "a body shorter than its announced length", handler: short, limit: 100,
			want: httpWant{fetchError: true, reason: objectstore.ReasonError, retryable: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, _ := startHTTP(t, tt.handler)
			store := storeOn(t, srv.URL, nil)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "a", Limit: tt.limit})

			assertHTTP(t, &tt.want, &obj, err)
		})
	}
}

func gzipped(t *testing.T, plain string) []byte {
	t.Helper()

	var out bytes.Buffer

	zw := gzip.NewWriter(&out)
	_, err := zw.Write([]byte(plain))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	return out.Bytes()
}

// TestHTTPStore_Compression: the store asks for no encoding and never decodes one. The bytes it returns, and the
// checksum that covers them, are the bytes of the body as served.
func TestHTTPStore_Compression(t *testing.T) {
	t.Parallel()

	t.Run("it asks for identity and gets the stored bytes", func(t *testing.T) {
		t.Parallel()

		plain := strings.Repeat("flags ", 500)
		packed := gzipped(t, plain)
		srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
				w.Header().Set("Content-Encoding", "gzip")
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write(packed)

				return
			}

			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(plain))
		}))
		store := storeOn(t, srv.URL, nil)

		obj, err := getHTTP(t.Context(), store, "a", "")

		require.NoError(t, err)
		assert.Equal(t, plain, string(obj.Bytes))
		assert.Equal(t, []string{encodingIdentity}, log.all()[0].header.Values("Accept-Encoding"))
	})

	tests := []struct {
		name     string
		encoding string
		wantErr  bool
	}{
		{name: "gzip is refused, not decoded", encoding: "gzip", wantErr: true},
		{name: "br is refused", encoding: "br", wantErr: true},
		{name: "a list is refused", encoding: "gzip, br", wantErr: true},
		{name: "identity is the bytes", encoding: encodingIdentity},
		{name: "IDENTITY is the bytes", encoding: "IDENTITY"},
		{name: "no encoding is the bytes", encoding: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			packed := gzipped(t, "payload")
			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.encoding != "" {
					w.Header().Set("Content-Encoding", tt.encoding)
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write(packed)
			}))
			store := storeOn(t, srv.URL, nil)

			obj, err := getHTTP(t.Context(), store, "a", "")

			if tt.wantErr {
				assertHTTP(t, &httpWant{
					fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPEncoding,
				}, &obj, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, packed, obj.Bytes, "the bytes as served: no transparent decoding")
		})
	}
}

// runValidatorCase serves the reply, reads the object with the held tag, and checks the result and the one request.
func runValidatorCase(t *testing.T, tt *validatorCase) {
	t.Helper()

	srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for name, value := range tt.reply.headers {
			w.Header().Set(name, value)
		}

		w.WriteHeader(tt.reply.status)

		if tt.reply.body != "" {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte(tt.reply.body))
		}
	}))
	store := storeOn(t, srv.URL, nil)

	obj, err := getHTTP(t.Context(), store, "a", tt.held)

	assertHTTP(t, &tt.want, &obj, err)

	if tt.want.body != "" {
		assert.Equal(t, tt.wantTag, obj.ETag)
	}

	seen := log.all()
	require.Len(t, seen, 1)
	assert.Equal(t, tt.wantIfNoneMatch, seen[0].header.Get("If-None-Match"))
	assert.Equal(t, tt.wantIfModifiedSince, seen[0].header.Get("If-Modified-Since"))
}

// TestHTTPStore_Validators: what the store sends and what tag it returns, for a server with an ETag, one with only
// a modification date, and one with neither.
func TestHTTPStore_Validators(t *testing.T) {
	t.Parallel()

	const (
		date    = "Sun, 15 Jun 2025 12:00:00 GMT"
		digestA = "sha256:" + "b4d6bf8e3f7d1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3"
	)

	tests := []validatorCase{
		{
			name:    "no tag held: an unconditional request, the tag is the ETag of the server",
			reply:   reply{status: 200, body: "v1", headers: map[string]string{headerETag: etagABC}},
			wantTag: tagETagABC, want: httpWant{body: "v1"},
		},
		{
			name: "an ETag held: If-None-Match, 304 is not modified", held: tagETagABC,
			wantIfNoneMatch: etagABC, reply: reply{status: 304}, want: httpWant{notModified: true},
		},
		{
			name: "an ETag held, the object changed", held: tagETagABC, wantIfNoneMatch: etagABC,
			reply:   reply{status: 200, body: "v2", headers: map[string]string{headerETag: `"def"`}},
			wantTag: `etag:"def"`, want: httpWant{body: "v2"},
		},
		{
			name: "a weak ETag is sent back as it came", held: `etag:W/"weak"`, wantIfNoneMatch: `W/"weak"`,
			reply: reply{status: 304}, want: httpWant{notModified: true},
		},
		{
			name:            "a server that ignores If-None-Match and sends the same ETag: not modified",
			held:            tagETagABC,
			wantIfNoneMatch: etagABC,
			reply:           reply{status: 200, body: "v1", headers: map[string]string{headerETag: etagABC}},
			want:            httpWant{notModified: true},
		},
		{
			name: "an ETag wins over a modification date",
			held: "",
			reply: reply{
				status:  200,
				body:    "v1",
				headers: map[string]string{headerETag: etagABC, headerLastModified: date},
			},
			wantTag: tagETagABC,
			want:    httpWant{body: "v1"},
		},
		{
			name:    "no ETag: the date and the digest are the tag",
			reply:   reply{status: 200, body: "v1", headers: map[string]string{headerLastModified: date}},
			wantTag: lmTag(date, "v1"), want: httpWant{body: "v1"},
		},
		{
			name: "a date held: If-Modified-Since, 304 is not modified", held: "lm:" + date + "|" + digestA,
			wantIfModifiedSince: date, reply: reply{status: 304}, want: httpWant{notModified: true},
		},
		{
			name:                "a date held, the object changed",
			held:                "lm:" + date + "|" + digestA,
			wantIfModifiedSince: date,
			reply: reply{
				status:  200,
				body:    "v2",
				headers: map[string]string{headerLastModified: "Mon, 16 Jun 2025 12:00:00 GMT"},
			},
			wantTag: lmTag("Mon, 16 Jun 2025 12:00:00 GMT", "v2"),
			want:    httpWant{body: "v2"},
		},
		{
			name: "a date held, a server that ignores the condition, the same date and bytes: not modified",
			held: lmTag(date, "v1"), wantIfModifiedSince: date,
			reply: reply{status: 200, body: "v1", headers: map[string]string{headerLastModified: date}},
			want:  httpWant{notModified: true},
		},
		{
			name: "a date held, a server that ignores the condition, the same date and other bytes: changed",
			held: lmTag(date, "v1"), wantIfModifiedSince: date,
			reply:   reply{status: 200, body: "v2", headers: map[string]string{headerLastModified: date}},
			wantTag: lmTag(date, "v2"), want: httpWant{body: "v2"},
		},
		{
			name:    "a date that is not a date is not a validator",
			reply:   reply{status: 200, body: "v1", headers: map[string]string{headerLastModified: "yesterday"}},
			wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
		{
			name:  "neither: the digest of the body is the tag, and nothing is asked",
			reply: reply{status: 200, body: "v1"}, wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
		{
			name: "neither, the same bytes: not modified, after a full answer", held: digestOf("v1"),
			reply: reply{status: 200, body: "v1"}, want: httpWant{notModified: true},
		},
		{
			name: "neither, other bytes: the object and its new digest", held: digestOf("v1"),
			reply: reply{status: 200, body: "v2"}, wantTag: digestOf("v2"), want: httpWant{body: "v2"},
		},
		{
			name: "a tag of another kind makes no condition", held: "9f8e7d",
			reply: reply{status: 200, body: "v1"}, wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
		{
			name: "an ETag tag that cannot be sent makes no condition", held: "etag:\"a\r\nX-Evil: 1\"",
			reply: reply{status: 200, body: "v1"}, wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
		{
			name: "a 304 to a request that made no condition is no answer: a digest is held", held: digestOf("v1"),
			reply: reply{status: 304},
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus,
			},
		},
		{
			name: "a 304 to a request that made no condition is no answer: the ETag cannot be sent",
			held: "etag:\"a\r\nX-Evil: 1\"", reply: reply{status: 304},
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus,
			},
		},
		{
			name: "a date held, answered with a date that is too recent to count",
			held: "lm:" + date + "|" + digestA, wantIfModifiedSince: date,
			reply: reply{
				status:  200,
				body:    "v3",
				headers: map[string]string{headerLastModified: date, headerDate: "Sun, 15 Jun 2025 12:00:01 GMT"},
			},
			// the date is one second older than the answer: it cannot tell two writes apart
			wantTag: digestOf("v3"), want: httpWant{body: "v3"},
		},
		{
			name: "a date more than two seconds older than the answer is a validator",
			reply: reply{
				status:  200,
				body:    "v1",
				headers: map[string]string{headerLastModified: date, headerDate: "Sun, 15 Jun 2025 12:00:02 GMT"},
			},
			wantTag: lmTag(date, "v1"), want: httpWant{body: "v1"},
		},
		{
			name: "a date in the future of the answer is no validator",
			reply: reply{
				status:  200,
				body:    "v1",
				headers: map[string]string{headerLastModified: date, headerDate: "Sun, 15 Jun 2025 11:00:00 GMT"},
			},
			wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
		{
			name: "a date tag whose date cannot be read makes no condition", held: "lm:garbage|" + digestA,
			reply: reply{status: 200, body: "v1"}, wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runValidatorCase(t, &tt)
		})
	}
}

func lmTag(date, body string) string {
	return "lm:" + date + "|" + strings.TrimPrefix(digestOf(body), "sha256:")
}

func digestOf(body string) string {
	tag := digestTag([]byte(body))

	return "sha256:" + strings.Trim(tag, `"`)
}

// TestHTTPStore_ALastModifiedTagCannotSeeARewriteThatKeepsTheDate documents the limit of the fallback: the date has a
// resolution of one second, and a server that answers 304 for an unchanged date cannot tell a rewrite that keeps it.
// This is why the ETag of the server comes first, and why the page says so.
func TestHTTPStore_ALastModifiedTagCannotSeeARewriteThatKeepsTheDate(t *testing.T) {
	t.Parallel()

	const date = "Sun, 15 Jun 2025 12:00:00 GMT"

	body := "v1"
	srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerLastModified, date)

		if r.Header.Get("If-Modified-Since") == date {
			w.WriteHeader(http.StatusNotModified)

			return
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(body))
	}))
	store := storeOn(t, srv.URL, nil)

	first, err := getHTTP(t.Context(), store, "a", "")
	require.NoError(t, err)

	body = "v2"

	_, err = getHTTP(t.Context(), store, "a", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the rewrite that keeps the date is not seen")

	// the same rewrite, seen by a full answer, is a change: a server with no validator is never wrong
	obj, err := getHTTP(t.Context(), store, "a", "")
	require.NoError(t, err)
	assert.Equal(t, "v2", string(obj.Bytes))
}

// TestHTTPStore_ASecondWriteInTheSameSecondIsSeen: a server that dates its files to the second answers 304 for a
// file that was written again in the second of the first answer. The date of such an answer is no validator, so the
// next check is a full read, and the second write is seen.
func TestHTTPStore_ASecondWriteInTheSameSecondIsSeen(t *testing.T) {
	t.Parallel()

	const (
		written = "Sun, 15 Jun 2025 12:00:00 GMT"
		served  = "Sun, 15 Jun 2025 12:00:00 GMT"
	)

	body := "v1"
	srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerLastModified, written)
		w.Header().Set(headerDate, served)

		if r.Header.Get("If-Modified-Since") == written {
			w.WriteHeader(http.StatusNotModified)

			return
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(body))
	}))
	store := storeOn(t, srv.URL, nil)

	first, err := getHTTP(t.Context(), store, "a", "")
	require.NoError(t, err)
	assert.Equal(t, digestOf("v1"), first.ETag, "a date as old as the answer is not the validator")

	body = "v2"

	obj, err := getHTTP(t.Context(), store, "a", first.ETag)
	require.NoError(t, err)
	assert.Equal(t, "v2", string(obj.Bytes))
}

// TestHTTPStore_CostOfACheck: a server with a validator answers a check with 304 and no body; one with none answers
// the whole body each time, and the store compares the digest. Either way a check is one request.
func TestHTTPStore_CostOfACheck(t *testing.T) {
	t.Parallel()

	const checks = 5

	body := strings.Repeat("x", 4096)

	tests := []struct {
		name string
		// etag is what the server sends; empty means no validator
		etag string
		// wantBodies is the number of full bodies the server sent: the first read, and the checks that cost one
		wantBodies int64
	}{
		{name: "a server with an ETag answers 304: no body", etag: `"v1"`, wantBodies: 1},
		{name: "a server with no validator answers the whole body each time", wantBodies: 1 + checks},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var bodies atomic.Int64

			srv, log := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.etag != "" {
					w.Header().Set(headerETag, tt.etag)

					if r.Header.Get("If-None-Match") == tt.etag {
						w.WriteHeader(http.StatusNotModified)

						return
					}
				}

				bodies.Add(1)

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(body))
			}))
			store := storeOn(t, srv.URL, nil)

			first, err := getHTTP(t.Context(), store, "a", "")
			require.NoError(t, err)

			for range checks {
				_, err = getHTTP(t.Context(), store, "a", first.ETag)
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			}

			assert.Equal(t, 1+checks, log.count(), "one request per check")
			assert.Equal(t, tt.wantBodies, bodies.Load())
		})
	}
}

// TestHTTPStore_ConditionalOutcomes completes the table of validators: every kind of tag held against every kind of
// answer. The store never says "not modified" for content it has not seen (a 304 only to a conditional request and
// to the ETag it sent, never a 412), and a tag of another kind is a change that costs one read.
func TestHTTPStore_ConditionalOutcomes(t *testing.T) {
	t.Parallel()

	const (
		date  = "Sun, 15 Jun 2025 12:00:00 GMT"
		other = `"def"`
	)

	tests := []validatorCase{
		{
			name: "an ETag held, a 304 that names another ETag: the held object is not the current one",
			held: tagETagABC, wantIfNoneMatch: etagABC,
			reply: reply{status: 304, headers: map[string]string{headerETag: other}},
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonError, cause: httpstore.ErrHTTPStatus,
			},
		},
		{
			name: "an ETag held, a 304 with the same ETag in the weak form: not modified",
			held: tagETagABC, wantIfNoneMatch: etagABC,
			reply: reply{status: 304, headers: map[string]string{headerETag: `W/"abc"`}},
			want:  httpWant{notModified: true},
		},
		{
			name: "a date held, a 304 that names an ETag: nothing to compare, not modified",
			held: lmTag(date, "v1"), wantIfModifiedSince: date,
			reply: reply{status: 304, headers: map[string]string{headerETag: other}},
			want:  httpWant{notModified: true},
		},
		{
			name: "an ETag held, a 412 is a refusal and never not modified",
			held: tagETagABC, wantIfNoneMatch: etagABC, reply: reply{status: 412},
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPStatus,
			},
		},
		{
			name: "a date held, a 412 is a refusal and never not modified",
			held: lmTag(date, "v1"), wantIfModifiedSince: date, reply: reply{status: 412},
			want: httpWant{
				fetchError: true, reason: objectstore.ReasonDenied, cause: httpstore.ErrHTTPStatus,
			},
		},
		{
			name: "an ETag held, identical bytes without any validator: the object (a new tag kind), not a guess",
			held: tagETagABC, wantIfNoneMatch: etagABC,
			reply: reply{status: 200, body: "v1"}, wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
		{
			name: "an ETag held, a 200 with a date only: the object",
			held: tagETagABC, wantIfNoneMatch: etagABC,
			reply:   reply{status: 200, body: "v1", headers: map[string]string{headerLastModified: date}},
			wantTag: lmTag(date, "v1"), want: httpWant{body: "v1"},
		},
		{
			name: "a digest held, a 200 with an ETag: the object",
			held: digestOf(
				"v1",
			),
			reply:   reply{status: 200, body: "v1", headers: map[string]string{headerETag: etagABC}},
			wantTag: tagETagABC,
			want:    httpWant{body: "v1"},
		},
		{
			name: "a date held, a 200 without a date and the same bytes: the object (a new tag kind)",
			held: lmTag(date, "v1"), wantIfModifiedSince: date,
			reply: reply{status: 200, body: "v1"}, wantTag: digestOf("v1"), want: httpWant{body: "v1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runValidatorCase(t, &tt)
		})
	}
}

// A server that matches If-None-Match by its start (the Go standard library does: "abc"x matches "abc") answers 304 to
// a validator that was never issued. The 304 names the real ETag, which is not the one held, so the store never says
// "not modified" for it: the held object is not the current one.
func TestHTTPStore_Get_MadeUpValidatorIsNeverNotModified(t *testing.T) {
	t.Parallel()

	srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerETag, etagABC)
		http.ServeContent(w, r, "a", time.Time{}, strings.NewReader("v1"))
	}))
	store := storeOn(t, srv.URL, nil)

	first, err := getHTTP(t.Context(), store, "a", "")
	require.NoError(t, err)

	_, err = getHTTP(t.Context(), store, "a", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the issued validator is unchanged")

	_, err = getHTTP(t.Context(), store, "a", tagETagABC+"x")
	require.NotErrorIs(t, err, objectstore.ErrNotModified, "a made-up validator is never unchanged")
	require.Error(t, err)
}

// RequestTimeout bounds the entire Store.Get operation (Authorize plus fetch), not each HTTP call individually. No row
// depends on how fast the machine is: the one that must time out has Authorize use up the whole budget (it waits for
// the end of its context, by definition), and the order of the events decides. If the fetch had a timeout of its own it
// would reach the server and succeed.
func TestHTTPStore_Get_CombinedTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		timeout            time.Duration
		authUsesTheBudget  bool
		wantErr            bool
		wantServerRequests int32
	}{
		{name: "authorize and fetch inside the budget", timeout: time.Minute, wantServerRequests: 1},
		{
			name:    "authorize used the whole budget: the fetch gets none and never reaches the server",
			timeout: 50 * time.Millisecond, authUsesTheBudget: true, wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var served atomic.Int32

			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				served.Add(1)
				w.WriteHeader(http.StatusOK)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(`{"flag":"v1"}`))
			}))

			store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
				cfg.RequestTimeout = tt.timeout
				cfg.Authorize = func(ctx context.Context, _ *http.Client) (string, error) {
					if tt.authUsesTheBudget {
						<-ctx.Done() // returns only when the budget is spent, however slow or fast the machine is
					}

					return "Bearer " + testsecret.Decode("dG9rZW4="), nil
				}
			})

			obj, err := getHTTP(t.Context(), store, "flags.json", "")
			assert.Equal(t, tt.wantServerRequests, served.Load())

			if tt.wantErr {
				require.ErrorIs(t, err, context.DeadlineExceeded)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, `{"flag":"v1"}`, string(obj.Bytes))
		})
	}
}

func (p *deadlineProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, ok := req.Context().Deadline()
	if !ok {
		deadline = time.Time{}
	}

	p.deadlines <- deadline

	resp, err := p.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	return resp, nil
}

// TestHTTPStore_Get_FetchSharesTheDeadlineOfAuthorize: the case where each leg fits alone and the sum does not, decided
// without a clock. The budget is one deadline, set once when Get begins: the context that Authorize receives and the
// context of the request that fetches have the SAME deadline, so whatever Authorize used is gone from the fetch. A
// store that gave the fetch a fresh timeout (or the remaining budget less a margin) would show a different instant.
// Authorize reaches the transport of the store through the client that it is given, and wraps it for this one call.
func TestHTTPStore_Get_FetchSharesTheDeadlineOfAuthorize(t *testing.T) {
	t.Parallel()

	srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`{"flag":"v1"}`))
	}))

	probe := &deadlineProbe{deadlines: make(chan time.Time, 4)}
	authorizeDeadline := make(chan time.Time, 1)

	store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
		cfg.RequestTimeout = time.Minute
		cfg.Authorize = func(ctx context.Context, client *http.Client) (string, error) {
			deadline, _ := ctx.Deadline()
			authorizeDeadline <- deadline

			probe.next = client.Transport
			client.Transport = probe

			return "Bearer " + testsecret.Decode("dG9rZW4="), nil
		}
	})

	obj, err := getHTTP(t.Context(), store, "flags.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"flag":"v1"}`, string(obj.Bytes))

	fromAuthorize := <-authorizeDeadline
	fromFetch := <-probe.deadlines

	assert.False(t, fromAuthorize.IsZero(), "the budget is a deadline")
	assert.True(t, fromAuthorize.Equal(fromFetch), "the fetch has the deadline that Authorize had, not a fresh one")
}
