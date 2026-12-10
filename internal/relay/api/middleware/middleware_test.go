package middleware_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	plainKey            = "tenant-key"
	nestedPath          = "/a/b"
	doc                 = "/doc"
	etagLower           = "etag"
	good                = "good"
	httpsAExample       = "https://a.example"
	humaName            = "huma"
	messageUnauthorized = `{"message":"Unauthorized"}`
	okTrue              = `{"ok":true}`
	other               = "other"
	subRequests         = "sub_requests_total"
	tea                 = "tea"
)

// newOK returns a handler that answers a JSON document.
func newOK() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(okTrue))
	})
}

func serve(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	return rec
}

// key is the context key under which the tests of the authentication read the key that was validated.
type key struct{}

// document is the output of the operation the huma entry points of the middleware are tested with.
type document struct {
	Body struct {
		Name string `json:"name"`
	}
	Status int
}

// humaHandler serves one operation, GET /doc, behind a huma API, with the middleware: the same behaviours as the
// [http.Handler] form are checked through it.
func humaHandler(
	handler func(context.Context, *struct{}) (*document, error), mws ...func(huma.Context, func(huma.Context)),
) http.Handler {
	mux := http.NewServeMux()
	cfg := huma.DefaultConfig("test", fixtures.VersionOneZeroZero)
	cfg.OpenAPIPath, cfg.DocsPath, cfg.SchemasPath = "", "", ""
	cfg.CreateHooks = nil
	huma.Register(humago.New(mux, cfg), huma.Operation{
		OperationID: "doc", Method: http.MethodGet, Path: doc, Middlewares: mws,
	}, handler)

	return mux
}

func okDocument(context.Context, *struct{}) (*document, error) {
	out := &document{Status: http.StatusOK}
	out.Body.Name = "x"

	return out, nil
}

// TestKeyAuth checks the authentication through its two entry points: a [http.Handler] and a huma operation.
func TestKeyAuth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers    map[string]string
		name       string
		entry      string
		wantBody   string
		wantKey    string
		body       string
		wantStatus int
		skip       bool
		// wantClose is true when the refusal tells the server to close the connection: the body is not read.
		wantClose bool
	}{
		{
			name: "plain string key", entry: fixtures.KindHTTP, headers: map[string]string{headerUpper: plainKey},
			wantStatus: http.StatusOK, wantKey: plainKey,
		},
		{
			name: "UUID shaped key", entry: fixtures.KindHTTP, headers: map[string]string{headerUpper: uuidKey()},
			wantStatus: http.StatusOK, wantKey: uuidKey(),
		},
		{
			name: "UUID shaped bearer", entry: fixtures.KindHTTP,
			headers:    map[string]string{protocol.HeaderAuthorization: "Bearer " + uuidKey()},
			wantStatus: http.StatusOK, wantKey: uuidKey(),
		},
		{
			name: "huma UUID shaped key", entry: humaName, headers: map[string]string{headerUpper: uuidKey()},
			wantStatus: http.StatusOK, wantKey: uuidKey(),
		},
		{
			name: "refusal with a body closes the connection", entry: fixtures.KindHTTP, body: "{}",
			headers:    map[string]string{headerUpper: badKey},
			wantStatus: http.StatusUnauthorized, wantBody: messageUnauthorized + "\n", wantClose: true,
		},
		{
			name: "huma refusal with a body closes the connection", entry: humaName, body: "{}",
			headers:    map[string]string{headerUpper: badKey},
			wantStatus: http.StatusUnauthorized, wantBody: messageUnauthorized + "\n", wantClose: true,
		},
		{
			name: "accepted request with a body keeps the connection", entry: fixtures.KindHTTP, body: "{}",
			headers: map[string]string{headerUpper: good}, wantStatus: http.StatusOK, wantKey: good,
		},
		{
			name: "refusal without a body keeps the connection", entry: fixtures.KindHTTP,
			headers:    map[string]string{headerUpper: badKey},
			wantStatus: http.StatusUnauthorized, wantBody: messageUnauthorized + "\n",
		},
		{
			name:       "bearer",
			entry:      fixtures.KindHTTP,
			headers:    map[string]string{protocol.HeaderAuthorization: bearerGood()},
			wantStatus: http.StatusOK,
			wantKey:    good,
		},
		{
			name:       "bearer lower case",
			entry:      fixtures.KindHTTP,
			headers:    map[string]string{protocol.HeaderAuthorization: "bearer " + testsecret.Decode("Z29vZA==")},
			wantStatus: http.StatusOK,
			wantKey:    good,
		},
		{
			name: headerLower, entry: fixtures.KindHTTP, headers: map[string]string{headerUpper: good},
			wantStatus: http.StatusOK, wantKey: good,
		},
		{
			name:  "x-api-key wins over bearer",
			entry: fixtures.KindHTTP,
			headers: map[string]string{
				headerUpper:                  testsecret.Decode("YmFk"),
				protocol.HeaderAuthorization: bearerGood(),
			},
			wantStatus: http.StatusUnauthorized,
			wantBody:   messageUnauthorized + "\n",
		},
		{
			name: "no header", entry: fixtures.KindHTTP, wantStatus: http.StatusUnauthorized,
			wantBody: `{"message":"missing value in request header"}` + "\n",
		},
		{
			name:       "not a bearer",
			entry:      fixtures.KindHTTP,
			headers:    map[string]string{protocol.HeaderAuthorization: "Basic good"},
			wantStatus: http.StatusUnauthorized,
			wantBody:   `{"message":"invalid value in request header"}` + "\n",
		},
		{
			name:       "empty bearer",
			entry:      fixtures.KindHTTP,
			headers:    map[string]string{protocol.HeaderAuthorization: "Bearer "},
			wantStatus: http.StatusUnauthorized,
			wantBody:   `{"message":"invalid value in request header"}` + "\n",
		},
		{
			name:       "wrong key",
			entry:      fixtures.KindHTTP,
			headers:    map[string]string{protocol.HeaderAuthorization: "Bearer bad"},
			wantStatus: http.StatusUnauthorized,
			wantBody:   `{"message":"authenticating the API key: code=401, message=invalid key"}` + "\n",
		},
		{name: "skipped", entry: fixtures.KindHTTP, skip: true, wantStatus: http.StatusOK},
		{
			name:       "huma bearer",
			entry:      humaName,
			headers:    map[string]string{protocol.HeaderAuthorization: bearerGood()},
			wantStatus: http.StatusOK,
			wantKey:    good,
		},
		{
			name: "huma x-api-key", entry: humaName, headers: map[string]string{headerUpper: good},
			wantStatus: http.StatusOK, wantKey: good,
		},
		{
			name: "huma no key", entry: humaName, wantStatus: http.StatusUnauthorized,
			wantBody: `{"message":"missing value in request header"}` + "\n",
		},
		{
			name: "huma wrong key", entry: humaName, headers: map[string]string{headerUpper: testsecret.Decode("YmFk")},
			wantStatus: http.StatusUnauthorized, wantBody: messageUnauthorized + "\n",
		},
		{name: "huma skipped", entry: humaName, skip: true, wantStatus: http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var gotKey string

			handler := keyAuthHandler(tt.entry == humaName, tt.skip, &gotKey)
			if tt.body != "" {
				handler = withGetRoute(handler)
			}

			req := keyAuthRequest(t, tt.headers, tt.body)

			rec := serve(handler, req)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantKey, gotKey)

			wantConn := ""
			if tt.wantClose {
				wantConn = "close"
			}

			assert.Equal(t, wantConn, rec.Header().Get("Connection"))

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, rec.Body.String())
			}
		})
	}
}

const badKey = "bad"

// keyAuthHandler is the handler behind the key authentication, as a huma operation or a plain handler. It writes the
// key that reached it to gotKey.
func keyAuthHandler(viaHuma, skip bool, gotKey *string) http.Handler {
	auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
		Validator: func(ctx context.Context, k string) (context.Context, bool) {
			return context.WithValue(ctx, key{}, k), k == good || k == plainKey || k == uuidKey()
		},
		Skipper:        func() bool { return skip },
		AllowAnonymous: false,
	})

	if viaHuma {
		return humaHandler(func(ctx context.Context, in *struct{}) (*document, error) {
			*gotKey, _ = ctx.Value(key{}).(string)

			return okDocument(ctx, in)
		}, auth.Huma())
	}

	return auth.HTTP()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*gotKey, _ = r.Context().Value(key{}).(string)
		newOK().ServeHTTP(w, r)
	}))
}

// keyAuthRequest is a GET request with the headers, or a POST request when there is a body.
func keyAuthRequest(t *testing.T, headers map[string]string, body string) *http.Request {
	t.Helper()

	method, reqBody := http.MethodGet, io.Reader(nil)
	if body != "" {
		method, reqBody = http.MethodPost, strings.NewReader(body)
	}

	req := httptest.NewRequestWithContext(t.Context(), method, doc, reqBody)
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	if body != "" {
		req.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}

	return req
}

// withGetRoute makes a POST request reach the GET route of the huma handler: the method is what the test varies, the
// route is the same.
func withGetRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Method = http.MethodGet
		next.ServeHTTP(w, r)
	})
}

// TestKeyAuth_Anonymous checks the requests without a key: they reach the validator with an empty key only when the
// middleware allows it, and a request that carries a key, right or wrong, never does.
func TestKeyAuth_Anonymous(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers       map[string]string
		name          string
		entry         string
		wantBody      string
		wantKey       string
		wantValidated []string
		wantStatus    int
		allow         bool
		anonymousOK   bool
	}{
		{
			name: "no key, anonymous allowed and served", entry: fixtures.KindHTTP, allow: true, anonymousOK: true,
			wantStatus: http.StatusOK, wantValidated: []string{""},
		},
		{
			name: "no key, anonymous allowed but no flag set", entry: fixtures.KindHTTP, allow: true,
			wantStatus: http.StatusUnauthorized, wantValidated: []string{""},
			wantBody: `{"message":"missing value in request header"}` + "\n",
		},
		{
			name: "no key, anonymous not allowed", entry: fixtures.KindHTTP, anonymousOK: true,
			wantStatus: http.StatusUnauthorized, wantBody: `{"message":"missing value in request header"}` + "\n",
		},
		{
			name: "a wrong key never falls back to anonymous", entry: fixtures.KindHTTP, allow: true, anonymousOK: true,
			headers:    map[string]string{headerUpper: badKey},
			wantStatus: http.StatusUnauthorized, wantValidated: []string{badKey}, wantBody: messageUnauthorized + "\n",
		},
		{
			name: "a wrong bearer never falls back to anonymous", entry: fixtures.KindHTTP, allow: true,
			anonymousOK: true, headers: map[string]string{protocol.HeaderAuthorization: "Bearer " + badKey},
			wantStatus: http.StatusUnauthorized, wantValidated: []string{badKey},
			wantBody: `{"message":"authenticating the API key: code=401, message=invalid key"}` + "\n",
		},
		{
			name: "an authorization that is not a bearer never falls back to anonymous", entry: fixtures.KindHTTP,
			allow: true, anonymousOK: true, headers: map[string]string{protocol.HeaderAuthorization: "Basic good"},
			wantStatus: http.StatusUnauthorized, wantBody: `{"message":"invalid value in request header"}` + "\n",
		},
		{
			name: "a good key is validated as it is", entry: fixtures.KindHTTP, allow: true, anonymousOK: true,
			headers:    map[string]string{headerUpper: good},
			wantStatus: http.StatusOK, wantKey: good, wantValidated: []string{good},
		},
		{
			name: "huma, no key, anonymous served", entry: humaName, allow: true, anonymousOK: true,
			wantStatus: http.StatusOK, wantValidated: []string{""},
		},
		{
			name: "huma, a wrong key never falls back to anonymous", entry: humaName, allow: true, anonymousOK: true,
			headers:    map[string]string{headerUpper: badKey},
			wantStatus: http.StatusUnauthorized, wantValidated: []string{badKey}, wantBody: messageUnauthorized + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var validated []string

			auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
				AllowAnonymous: tt.allow,
				Validator: func(ctx context.Context, k string) (context.Context, bool) {
					validated = append(validated, k)

					return context.WithValue(ctx, key{}, k), k == good || (k == "" && tt.anonymousOK)
				},
				Skipper: nil,
			})

			var (
				gotKey  string
				handler http.Handler
			)
			if tt.entry == humaName {
				handler = humaHandler(func(ctx context.Context, in *struct{}) (*document, error) {
					gotKey, _ = ctx.Value(key{}).(string)

					return okDocument(ctx, in)
				}, auth.Huma())
			} else {
				handler = auth.HTTP()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotKey, _ = r.Context().Value(key{}).(string)
					newOK().ServeHTTP(w, r)
				}))
			}

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, doc, nil)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}

			rec := serve(handler, req)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantKey, gotKey)
			assert.Equal(t, tt.wantValidated, validated)

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, rec.Body.String())
			}
		})
	}
}

func TestVersionHeader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantNew  string
		disabled bool
	}{
		{name: "enabled", wantNew: fixtures.VersionOneZeroZero},
		{name: "disabled", disabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := serve(
				middleware.VersionHeader(fixtures.VersionOneZeroZero, tt.disabled)(newOK()),
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil),
			)
			assert.Equal(t, tt.wantNew, rec.Header().Get(middleware.VersionHeaderName))
			assert.Equal(t, tt.wantNew, rec.Header().Get(middleware.LegacyVersionHeaderName))
		})
	}
}

func TestCORS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers     map[string]string
		name        string
		method      string
		wantOrigin  string
		wantMethods string
		wantHeaders string
		wantStatus  int
	}{
		{name: "no origin", method: http.MethodGet, wantStatus: http.StatusOK},
		{
			name:       "simple request",
			method:     http.MethodGet,
			headers:    map[string]string{protocol.HeaderOrigin: httpsAExample},
			wantStatus: http.StatusOK,
			wantOrigin: "*",
		},
		{
			name:   "options without request method",
			method: http.MethodOptions,
			headers: map[string]string{
				protocol.HeaderOrigin: httpsAExample,
			},
			wantStatus: http.StatusOK,
			wantOrigin: "*",
		},
		{
			name: "preflight", method: http.MethodOptions, headers: map[string]string{
				protocol.HeaderOrigin: httpsAExample, "Access-Control-Request-Method": "POST",
				"Access-Control-Request-Headers": headerLower,
			}, wantStatus: http.StatusNoContent, wantOrigin: "*", wantMethods: "GET,HEAD,PUT,PATCH,POST,DELETE",
			wantHeaders: headerLower,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), tt.method, "/", nil)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}

			rec := serve(middleware.CORS()(newOK()), req)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantOrigin, rec.Header().Get("Access-Control-Allow-Origin"))
			assert.Equal(t, tt.wantMethods, rec.Header().Get("Access-Control-Allow-Methods"))
			assert.Equal(t, tt.wantHeaders, rec.Header().Get("Access-Control-Allow-Headers"))
			assert.Contains(t, rec.Header().Values("Vary"), protocol.HeaderOrigin)
		})
	}
}

// TestValidator checks the middleware of an operation whose handler names the tag of its answer: the tag goes with a
// 200 and a 304 only, a 304 has no body, and the handler builds nothing for a request that holds the tag.
func TestValidator(t *testing.T) {
	t.Parallel()

	const tag = `"v1"`

	tests := []struct {
		name        string
		tag         string
		wantBody    string
		wantETag    string
		ifNoneMatch []string
		status      int
		wantStatus  int
		wantBuilt   int
		failing     bool
	}{
		{
			name: "no condition", tag: tag, wantStatus: http.StatusOK, wantBody: `{"name":"x"}` + "\n",
			wantETag: tag, wantBuilt: 1,
		},
		{name: "matching", tag: tag, ifNoneMatch: []string{tag}, wantStatus: http.StatusNotModified, wantETag: tag},
		{
			name: "matching weak", tag: tag, ifNoneMatch: []string{"W/" + tag}, wantStatus: http.StatusNotModified,
			wantETag: tag,
		},
		{
			name:        "matching in a list",
			tag:         tag,
			ifNoneMatch: []string{`"a", ` + tag},
			wantStatus:  http.StatusNotModified,
			wantETag:    tag,
		},
		{
			name: "matching on the second line", tag: tag, ifNoneMatch: []string{`"a"`, tag},
			wantStatus: http.StatusNotModified, wantETag: tag,
		},
		{name: "star", tag: tag, ifNoneMatch: []string{"*"}, wantStatus: http.StatusNotModified, wantETag: tag},
		{
			name: "another tag", tag: tag, ifNoneMatch: []string{`"v0"`}, wantStatus: http.StatusOK,
			wantBody: `{"name":"x"}` + "\n", wantETag: tag, wantBuilt: 1,
		},
		{
			name:        "no tag named",
			ifNoneMatch: []string{tag},
			wantStatus:  http.StatusOK,
			wantBody:    `{"name":"x"}` + "\n",
			wantBuilt:   1,
		},
		{
			name: "an error answer carries no tag", tag: tag, failing: true, wantStatus: http.StatusTeapot,
			wantBody: `{"Message":"tea","Code":418}` + "\n", wantBuilt: 1,
		},
		{
			name: "an answer with another status carries no tag", tag: tag, status: http.StatusAccepted,
			wantStatus: http.StatusAccepted, wantBody: `{"name":"x"}` + "\n", wantBuilt: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			built := 0

			handler := humaHandler(func(ctx context.Context, _ *struct{}) (*document, error) {
				// a handler that fails after it named the tag: the error answer must not carry it
				if middleware.Revalidate(ctx, tt.tag) && !tt.failing {
					return &document{Status: http.StatusNotModified}, nil
				}

				built++

				if tt.failing {
					return nil, helper.NewHTTPError(http.StatusTeapot, tea)
				}

				out := &document{Status: http.StatusOK}
				if tt.status != 0 {
					out.Status = tt.status
				}

				out.Body.Name = "x"

				return out, nil
			}, middleware.Validator())

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, doc, nil)
			for _, line := range tt.ifNoneMatch {
				req.Header.Add(protocol.HeaderIfNoneMatch, line)
			}

			rec := serve(handler, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantBody, rec.Body.String())
			assert.Equal(t, tt.wantETag, rec.Header().Get(protocol.HeaderETag))
			assert.Equal(t, tt.wantBuilt, built)
		})
	}
}

// TestRevalidate checks the answer of a handler that runs without the middleware: it names nothing and never matches.
func TestRevalidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		tag  string
		want bool
	}{
		{name: "a tag", tag: `"v1"`, want: false},
		{name: "no tag", tag: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, middleware.Revalidate(t.Context(), tt.tag))
		})
	}
}

// TestBodyTag checks the tag of a body: strong, the length and the SHA-1 in hexadecimal.
func TestBodyTag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "empty", body: "", want: `"0-da39a3ee5e6b4b0d3255bfef95601890afd80709"`},
		{
			name: "the flag change body of the fixture answers",
			body: `{"flags":{"test-flag":1012343640,"test-flag2":4000570807},"hash":2288668776}` + "\n",
			want: `"77-acddbd6524b942c89c572237829efa3fef4c15de"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, middleware.BodyTag([]byte(tt.body)))
		})
	}
}

// TestDeprecatedAlias checks the headers that point to the replacement of a deprecated endpoint.
func TestDeprecatedAlias(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		replacement string
		wantLink    string
	}{
		{name: "new endpoint", replacement: "/new", wantLink: `</new>; rel="successor-version"`},
		{name: "other endpoint", replacement: "/stream/v1/x", wantLink: `</stream/v1/x>; rel="successor-version"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := serve(
				middleware.DeprecatedAlias(tt.replacement)(newOK()),
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/old", nil),
			)
			assert.Equal(t, "true", rec.Header().Get("Deprecation"))
			assert.Equal(t, tt.wantLink, rec.Header().Get("Link"))
		})
	}
}

// TestChain checks that the first middleware of a chain is the outermost.
func TestChain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  string
		names []string
	}{
		{name: "three", names: []string{"a", "b", "c"}, want: "abc"},
		{name: "one", names: []string{"a"}, want: "a"},
		{name: "none", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				order bytes.Buffer
				mws   []middleware.Func
			)
			for _, name := range tt.names {
				mws = append(mws, func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						order.WriteString(name)
						next.ServeHTTP(w, r)
					})
				})
			}

			serve(
				middleware.Chain(newOK(), mws...),
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil),
			)
			assert.Equal(t, tt.want, order.String())
		})
	}
}

// TestPrometheus checks the series of the HTTP metrics, and that they are registered once.
func TestPrometheus(t *testing.T) {
	t.Parallel()

	allLabels := []string{"code=200", "host=example.com", "method=GET", "url=/items/:id"}

	tests := []struct {
		wantSeries   map[string][]string
		name         string
		flood        int
		floodStatus  int
		wantRequests int
		preRegister  bool
		wantRegister bool
	}{
		{
			// the host and the path that no route serves are the client's: their series are bounded.
			name: "series of hosts and paths chosen by the client are bounded", wantRegister: true, flood: 500,
			wantRequests: 66, floodStatus: http.StatusOK,
		},
		{
			// a refused request takes no slot: its host and path are "other" whatever their number.
			name: "a flood of refused requests adds one series", wantRegister: true, flood: 500,
			wantRequests: 2, floodStatus: http.StatusNotFound,
		},
		{
			name: "series", wantRegister: true, wantRequests: 1,
			wantSeries: map[string][]string{
				subRequests: allLabels, "sub_request_duration_seconds": allLabels,
				"sub_request_size_bytes": allLabels, "sub_response_size_bytes": allLabels,
			},
		},
		{name: "registered twice", preRegister: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()

			cfg := middleware.PrometheusConfig{
				Registerer:        reg,
				Subsystem:         subsystem,
				HistogramOptsFunc: nil,
			}
			if tt.preRegister {
				_, err := middleware.Prometheus(cfg)
				require.NoError(t, err)
			}

			prom, err := middleware.Prometheus(cfg)
			if !tt.wantRegister {
				require.Error(t, err, "the metrics are registered once")

				return
			}

			require.NoError(t, err)

			serve(prom(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Pattern = "GET /items/{id}"

				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tea))
			})), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/items/42", nil))

			floodUnrouted(t, prom, tt.flood, tt.floodStatus)

			got, requests := gatherSeries(t, reg)

			if tt.wantSeries != nil {
				assert.Equal(t, tt.wantSeries, got)
			}

			assert.Equal(t, tt.wantRequests, requests)
		})
	}
}

// floodUnrouted sends flood requests of other hosts and paths that no route serves, and that the handler answers
// with the status.
func floodUnrouted(t *testing.T, prom func(http.Handler) http.Handler, flood, status int) {
	t.Helper()

	unrouted := prom(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Pattern = "/"

		w.WriteHeader(status)
	}))

	for i := range flood {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/nowhere/"+strconv.Itoa(i), nil)
		req.Host = "host-" + strconv.Itoa(i) + ".example"
		serve(unrouted, req)
	}
}

// gatherSeries returns the labels of the series of every family, and the number of series of the requests family.
func gatherSeries(t *testing.T, reg *prometheus.Registry) (map[string][]string, int) {
	t.Helper()

	families, err := reg.Gather()
	require.NoError(t, err)

	got := map[string][]string{}
	requests := 0

	for _, family := range families {
		if family.GetName() == subRequests {
			requests = len(family.GetMetric())
		}

		for _, m := range family.GetMetric() {
			labels := make([]string, 0, len(m.GetLabel()))
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}

			got[family.GetName()] = labels
		}
	}

	return got, requests
}

// A flood of refused requests (a wrong key, a path no route serves) can not fill the slots of the host label: the host
// of a request that is served afterwards still has its own series. A method that a client made up has no series.
func TestPrometheus_RefusedFloodKeepsLabels(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()

	prom, err := middleware.Prometheus(middleware.PrometheusConfig{
		Registerer:        reg,
		Subsystem:         subsystem,
		HistogramOptsFunc: nil,
	})
	require.NoError(t, err)

	handler := prom(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Pattern = "/"

		if r.Header.Get("X-Test-Refused") != "" {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		w.WriteHeader(http.StatusOK)
	}))

	for i := range 500 {
		req := httptest.NewRequestWithContext(t.Context(), "M"+strconv.Itoa(i), "/nowhere/"+strconv.Itoa(i), nil)
		req.Host = "junk-" + strconv.Itoa(i) + ".example"
		req.Header.Set("X-Test-Refused", "1")
		serve(handler, req)
	}

	served := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	served.Host = "real.example"
	serve(handler, served)

	families, err := reg.Gather()
	require.NoError(t, err)

	var series []string

	for _, family := range families {
		if family.GetName() != subRequests {
			continue
		}

		for _, m := range family.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}

			series = append(series, strings.Join(labels, ","))
		}
	}

	assert.ElementsMatch(t, []string{
		"code=401,host=other,method=other,url=other",
		"code=200,host=real.example,method=GET,url=/",
	}, series)
}

func TestRoutePattern(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		pattern string
		want    string
	}{
		{name: "no route matched", pattern: "/", want: nestedPath},
		{name: "no pattern", pattern: "", want: nestedPath},
		{name: "static route", pattern: "GET /health", want: "/health"},
		{name: "parameter", pattern: "POST /v1/feature/{flagKey}/eval", want: "/v1/feature/:flagKey/eval"},
		{name: "two parameters", pattern: "/a/{x}/b/{y}", want: "/a/:x/b/:y"},
		{name: "rest of the path", pattern: "GET /files/{path...}", want: "/files/*"},
		{name: "anchored path", pattern: "GET /debug/pprof/{$}", want: "/debug/pprof/"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, nestedPath, nil)
			req.Pattern = tt.pattern
			assert.Equal(t, tt.want, middleware.RoutePattern(req))
		})
	}
}

func TestNoSniff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handler    http.Handler
		name       string
		wantStatus int
	}{
		{name: "not found", handler: http.NotFoundHandler(), wantStatus: http.StatusNotFound},
		{
			name:       "a handler that writes nothing",
			handler:    http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
			wantStatus: http.StatusOK,
		},
		{name: "a handler that writes a body", handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "{}")
		}), wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			middleware.NoSniff()(
				tt.handler,
			).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, protocol.NoSniff, rec.Header().Get(protocol.HeaderContentTypeOptions))
		})
	}
}

// TestKeyAuth_HumaValidated checks the authentication and the validator in one middleware against the two middlewares
// it replaces: [middleware.KeyAuth.Huma] followed by [middleware.Validator] gives the same status, headers and body
// for every request, the handler sees the value of the authentication and the validator in the one context it is
// given, it is not called for a refused request, and it builds the answer at most once.
func TestKeyAuth_HumaValidated(t *testing.T) {
	t.Parallel()

	const tag = `"v1"`

	body := `{"name":"x"}` + "\n"

	tests := []struct {
		name        string
		key         string
		wantBody    string
		wantETag    string
		wantKey     string
		ifNoneMatch []string
		wantStatus  int
		wantBuilt   int
		anonymous   bool
	}{
		{
			name: "accepted", key: good, wantStatus: http.StatusOK, wantBody: body, wantETag: tag, wantKey: good,
			wantBuilt: 1,
		},
		{
			name: "accepted and the tag held", key: good, ifNoneMatch: []string{tag},
			wantStatus: http.StatusNotModified, wantETag: tag, wantKey: good,
		},
		{
			name: "accepted and another tag", key: good, ifNoneMatch: []string{`"v0"`}, wantStatus: http.StatusOK,
			wantBody: body, wantETag: tag, wantKey: good, wantBuilt: 1,
		},
		{
			name: "a weak tag", key: good, ifNoneMatch: []string{"W/" + tag}, wantStatus: http.StatusNotModified,
			wantETag: tag, wantKey: good,
		},
		{
			name: "any tag", key: good, ifNoneMatch: []string{"*"}, wantStatus: http.StatusNotModified, wantETag: tag,
			wantKey: good,
		},
		{
			name: "a malformed condition", key: good, ifNoneMatch: []string{"v1"}, wantStatus: http.StatusOK,
			wantBody: body, wantETag: tag, wantKey: good, wantBuilt: 1,
		},
		{
			name: "a list with one match", key: good, ifNoneMatch: []string{`"a", ` + tag + `, "b"`},
			wantStatus: http.StatusNotModified, wantETag: tag, wantKey: good,
		},
		{
			name: "the match on the second line", key: good, ifNoneMatch: []string{`"a"`, tag},
			wantStatus: http.StatusNotModified, wantETag: tag, wantKey: good,
		},
		{
			name: "refused", key: badKey, ifNoneMatch: []string{tag}, wantStatus: http.StatusUnauthorized,
			wantBody: messageUnauthorized + "\n",
		},
		{
			name: "refused without a key", ifNoneMatch: []string{tag}, wantStatus: http.StatusUnauthorized,
			wantBody: `{"message":"missing value in request header"}` + "\n",
		},
		{
			name: "refused with any tag", key: badKey, ifNoneMatch: []string{"*"}, wantStatus: http.StatusUnauthorized,
			wantBody: messageUnauthorized + "\n",
		},
		{
			name: "anonymous", anonymous: true, wantStatus: http.StatusOK, wantBody: body, wantETag: tag,
			wantBuilt: 1,
		},
		{
			name: "anonymous and the tag held", anonymous: true, ifNoneMatch: []string{tag},
			wantStatus: http.StatusNotModified, wantETag: tag,
		},
		{
			name: "anonymous with a wrong key", anonymous: true, key: badKey, ifNoneMatch: []string{tag},
			wantStatus: http.StatusUnauthorized, wantBody: messageUnauthorized + "\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// run serves the request through the middleware, and reports what the handler saw.
			run := func(chain func(middleware.KeyAuth) []func(huma.Context, func(huma.Context))) (
				*httptest.ResponseRecorder, string, int, int,
			) {
				var gotKey string

				calls, built := 0, 0

				auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
					Validator: func(ctx context.Context, k string) (context.Context, bool) {
						// a public flag set: the key-less request is accepted, a wrong key never is
						return context.WithValue(ctx, key{}, k), k == good || (k == "" && tt.anonymous)
					},
					Skipper:        nil,
					AllowAnonymous: tt.anonymous,
				})

				handler := humaHandler(func(ctx context.Context, _ *struct{}) (*document, error) {
					calls++

					gotKey, _ = ctx.Value(key{}).(string)

					if middleware.Revalidate(ctx, tag) {
						return &document{Status: http.StatusNotModified}, nil
					}

					built++

					out := &document{Status: http.StatusOK}
					out.Body.Name = "x"

					return out, nil
				}, chain(auth)...)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, doc, nil)

				if tt.key != "" {
					req.Header.Set(helper.XAPIKeyHeader, tt.key)
				}

				for _, line := range tt.ifNoneMatch {
					req.Header.Add(protocol.HeaderIfNoneMatch, line)
				}

				return serve(handler, req), gotKey, calls, built
			}

			merged, gotKey, calls, built := run(func(a middleware.KeyAuth) []func(huma.Context, func(huma.Context)) {
				return []func(huma.Context, func(huma.Context)){a.HumaValidated()}
			})
			old, oldKey, oldCalls, oldBuilt := run(func(a middleware.KeyAuth) []func(huma.Context, func(huma.Context)) {
				return []func(huma.Context, func(huma.Context)){a.Huma(), middleware.Validator()}
			})

			assert.Equal(t, old.Code, merged.Code)
			assert.Equal(t, old.Header(), merged.Header())
			assert.Equal(t, old.Body.String(), merged.Body.String())
			assert.Equal(t, oldKey, gotKey)
			assert.Equal(t, oldCalls, calls)
			assert.Equal(t, oldBuilt, built)

			assert.Equal(t, tt.wantStatus, merged.Code)
			assert.Equal(t, tt.wantBody, merged.Body.String())
			assert.Equal(t, tt.wantETag, merged.Header().Get(protocol.HeaderETag))
			assert.Equal(t, tt.wantKey, gotKey)
			assert.Equal(t, tt.wantBuilt, built)
			assert.LessOrEqual(t, built, 1)

			if tt.wantStatus == http.StatusUnauthorized {
				assert.Zero(t, calls, "the handler is not called for a refused request")
			} else {
				assert.Equal(t, 1, calls)
			}
		})
	}
}

// TestPrometheus_SeriesCache verifies repeated routed requests reuse cached series and invalid UTF-8 labels
// are handled safely.
func TestPrometheus_SeriesCache(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		pattern    string
		host       string
		path       string
		repeat     int
		wantCount  int
		wantSeries int
	}{
		{
			name:       "routed cache hit",
			pattern:    "POST /ofrep/v1/evaluate/flags/{flagKey}",
			host:       "relay.example",
			path:       "/ofrep/v1/evaluate/flags/f1",
			repeat:     4,
			wantCount:  4,
			wantSeries: 1,
		},
		{
			name:       "invalid utf8 path sanitized",
			pattern:    "/",
			host:       "relay.example",
			path:       "/bad\xffpath",
			repeat:     2,
			wantCount:  2,
			wantSeries: 1,
		},
		{
			name:       "invalid utf8 host dropped safely",
			pattern:    "GET /health",
			host:       "bad\xffhost",
			path:       "/health",
			repeat:     2,
			wantCount:  0,
			wantSeries: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			prom, err := middleware.Prometheus(middleware.PrometheusConfig{
				Registerer:        reg,
				Subsystem:         subsystem,
				HistogramOptsFunc: nil,
			})
			require.NoError(t, err)

			handler := prom(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Pattern = tt.pattern

				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tea))
			}))

			for range tt.repeat {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
				req.Host = tt.host
				req.URL.Path = tt.path
				serve(handler, req)
			}

			families, err := reg.Gather()
			require.NoError(t, err)

			wantFamilies := []string{
				subRequests,
				"sub_request_duration_seconds",
				"sub_request_size_bytes",
				"sub_response_size_bytes",
			}

			countsByFamily := make(map[string]int, len(wantFamilies))
			seriesByFamily := make(map[string]int, len(wantFamilies))

			for _, family := range families {
				name := family.GetName()
				seriesByFamily[name] = len(family.GetMetric())

				for _, metric := range family.GetMetric() {
					switch {
					case metric.GetCounter() != nil:
						countsByFamily[name] += int(metric.GetCounter().GetValue())
					case metric.GetHistogram() != nil:
						countsByFamily[name] += int(metric.GetHistogram().GetSampleCount())
					}
				}
			}

			for _, name := range wantFamilies {
				assert.Equal(t, tt.wantSeries, seriesByFamily[name], name)
				assert.Equal(t, tt.wantCount, countsByFamily[name], name)
			}
		})
	}
}

func uuidKey() string {
	return testsecret.Decode("MGIzYzFhNTItOWYxZS00ZDVhLThmMGUtMmE2ZDdjMWI5ZTQ0")
}

func bearerGood() string {
	return "Bearer " + testsecret.Decode("Z29vZA==")
}

const (
	headerUpper = "X-API-Key"
	headerLower = "x-api-key"
)
