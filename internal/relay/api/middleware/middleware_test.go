package middleware_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	plainKey            = "tenant-key"
	nestedPath          = "/a/b"
	doc                 = "/doc"
	good                = "good"
	httpsAExample       = "https://a.example"
	humaName            = "huma"
	messageUnauthorized = `{"message":"Unauthorized"}`
	okTrue              = `{"ok":true}`
	basicGood           = "Basic good"
)

const badKey = "bad"

const (
	headerUpper = "X-API-Key"
	headerLower = "x-api-key"
)

// key is the context key under which the tests of the authentication read the key that was validated.
type key struct{}

// document is the output of the operation the huma entry points of the middleware are tested with.
type document struct {
	Body struct {
		Name string `json:"name"`
	}
	Status int
}

// resolvedSet is the flag set that the resolver of the tests hands to the handler.
type resolvedSet struct{ service.FlagSet }

// observedContext is the huma context that counts how often a header is read through it.
type observedContext struct {
	humaContext

	reads *int
}

// humaContext names the embedded interface: the embedded field of that name would hide its Context method.
type humaContext = huma.Context

// newOK returns a handler that answers a JSON document.
func newOK() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(okTrue))
	})
}

func serve(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	return rec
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
				headerUpper:                  "bad",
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
			headers:    map[string]string{protocol.HeaderAuthorization: basicGood},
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
			name: "huma wrong key", entry: humaName, headers: map[string]string{headerUpper: "bad"},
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

// keyAuthHandler is the handler behind the key authentication, as a huma operation or a plain handler. It writes the
// key that reached it to gotKey.
func keyAuthHandler(viaHuma, skip bool, gotKey *string) http.Handler {
	auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
		Resolve: nil,
		Validator: func(ctx context.Context, k string) (context.Context, bool) {
			return context.WithValue(ctx, key{}, k), k == good || k == plainKey || k == uuidKey()
		},
		Skipper:        func() bool { return skip },
		AllowAnonymous: false,
	})

	if viaHuma {
		return humaHandler(func(ctx context.Context, in *struct{}) (*document, error) {
			//nolint:errcheck // optional type assertion in test fake or helper
			*gotKey, _ = ctx.Value(key{}).(string)

			return okDocument(ctx, in)
		}, auth.Huma())
	}

	return auth.HTTP()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		//nolint:errcheck // optional type assertion in test fake or helper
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
			allow: true, anonymousOK: true, headers: map[string]string{protocol.HeaderAuthorization: basicGood},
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
				Resolve:        nil,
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
					//nolint:errcheck // optional type assertion in test fake or helper
					gotKey, _ = ctx.Value(key{}).(string)

					return okDocument(ctx, in)
				}, auth.Huma())
			} else {
				handler = auth.HTTP()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					//nolint:errcheck // optional type assertion in test fake or helper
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

// TestResolvingKeyAuth_HumaKeyOnlyValidated checks the authentication and the validator in one middleware against the
// two middlewares it replaces: [middleware.ResolvingKeyAuth.HumaKeyOnly] followed by the validator of [etag] gives the
// same status, headers and body for every request, the handler is not called for a refused request, and it builds the
// answer at most once.
func TestResolvingKeyAuth_HumaKeyOnlyValidated(t *testing.T) {
	t.Parallel()

	const tag = `"v1"`

	body := `{"name":"x"}` + "\n"

	tests := []struct {
		name        string
		key         string
		wantBody    string
		wantETag    string
		ifNoneMatch []string
		wantStatus  int
		wantBuilt   int
		anonymous   bool
	}{
		{
			name: "accepted", key: good, wantStatus: http.StatusOK, wantBody: body, wantETag: tag,
			wantBuilt: 1,
		},
		{
			name: "accepted and the tag held", key: good, ifNoneMatch: []string{tag},
			wantStatus: http.StatusNotModified, wantETag: tag,
		},
		{
			name: "accepted and another tag", key: good, ifNoneMatch: []string{`"v0"`}, wantStatus: http.StatusOK,
			wantBody: body, wantETag: tag, wantBuilt: 1,
		},
		{
			name: "a weak tag", key: good, ifNoneMatch: []string{"W/" + tag}, wantStatus: http.StatusNotModified,
			wantETag: tag,
		},
		{
			name: "any tag", key: good, ifNoneMatch: []string{"*"}, wantStatus: http.StatusNotModified, wantETag: tag,
		},
		{
			name: "a malformed condition", key: good, ifNoneMatch: []string{"v1"}, wantStatus: http.StatusOK,
			wantBody: body, wantETag: tag, wantBuilt: 1,
		},
		{
			name: "a list with one match", key: good, ifNoneMatch: []string{`"a", ` + tag + `, "b"`},
			wantStatus: http.StatusNotModified, wantETag: tag,
		},
		{
			name: "the match on the second line", key: good, ifNoneMatch: []string{`"a"`, tag},
			wantStatus: http.StatusNotModified, wantETag: tag,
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
			run := func(chain func(middleware.ResolvingKeyAuth) []func(huma.Context, func(huma.Context))) (
				*httptest.ResponseRecorder, int, int,
			) {
				calls, built := 0, 0

				auth, err := middleware.NewResolvingKeyAuth(middleware.KeyAuthConfig{
					Resolve: func(k string) (service.FlagSet, bool) {
						// a public flag set: the key-less request is accepted, a wrong key never is
						return nil, k == good || (k == "" && tt.anonymous)
					},
					Validator:      nil,
					Skipper:        nil,
					AllowAnonymous: tt.anonymous,
				})
				require.NoError(t, err)

				handler := humaHandler(func(ctx context.Context, _ *struct{}) (*document, error) {
					calls++

					if etag.Revalidate(ctx, tag) {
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

				return serve(handler, req), calls, built
			}

			merged, calls, built := run(func(a middleware.ResolvingKeyAuth) []func(huma.Context, func(huma.Context)) {
				return []func(huma.Context, func(huma.Context)){a.HumaKeyOnlyValidated(etag.Policy{})}
			})
			validator, err := etag.Validator()
			require.NoError(t, err)

			old, oldCalls, oldBuilt := run(
				func(a middleware.ResolvingKeyAuth) []func(huma.Context, func(huma.Context)) {
					return []func(huma.Context, func(huma.Context)){a.HumaKeyOnly(), validator}
				},
			)

			assert.Equal(t, old.Code, merged.Code)
			assert.Equal(t, old.Header(), merged.Header())
			assert.Equal(t, old.Body.String(), merged.Body.String())
			assert.Equal(t, oldCalls, calls)
			assert.Equal(t, oldBuilt, built)

			assert.Equal(t, tt.wantStatus, merged.Code)
			assert.Equal(t, tt.wantBody, merged.Body.String())
			assert.Equal(t, tt.wantETag, merged.Header().Get(protocol.HeaderETag))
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

func uuidKey() string {
	return testsecret.Decode("MGIzYzFhNTItOWYxZS00ZDVhLThmMGUtMmE2ZDdjMWI5ZTQ0")
}

func bearerGood() string {
	return "Bearer " + testsecret.Decode("Z29vZA==")
}

// The documentation of an operation says whether its key is optional: that is the AllowAnonymous of the configuration.
func TestKeyAuth_AllowsAnonymous(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		anonymous bool
	}{
		{name: "a key is required"},
		{name: "a request without a key reaches the validator", anonymous: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
				Resolve:   nil,
				Validator: nil, Skipper: nil, AllowAnonymous: tt.anonymous,
			})

			assert.Equal(t, tt.anonymous, auth.AllowsAnonymous())
		})
	}
}

// bearerOf is the Authorization header of a bearer token.
func bearerOf(token string) string { return fmt.Sprintf("%s %s", "Bearer", token) }

// TestKeyAuth_Resolved checks that the entry that hands the flag set to the handler refuses and accepts exactly as
// [middleware.KeyAuth.HTTP] does, and that the handler gets the flag set of the key.
func TestKeyAuth_Resolved(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers     map[string]string
		name        string
		wantSet     bool
		allow       bool
		anonymousOK bool
		skip        bool
	}{
		{name: "x-api-key accepted", headers: map[string]string{headerUpper: good}, wantSet: true},
		{name: "x-api-key refused", headers: map[string]string{headerUpper: badKey}},
		{
			name: "authorization header accepted", wantSet: true,
			headers: map[string]string{protocol.HeaderAuthorization: bearerOf(good)},
		},
		{
			name:    "authorization header refused",
			headers: map[string]string{protocol.HeaderAuthorization: bearerOf(badKey)},
		},
		{name: "not a bearer", headers: map[string]string{protocol.HeaderAuthorization: basicGood}},
		{name: "no key"},
		{name: "no key, anonymous served", allow: true, anonymousOK: true, wantSet: true},
		{name: "no key, anonymous not served", allow: true},
		{name: "a wrong key never falls back to anonymous", allow: true, anonymousOK: true,
			headers: map[string]string{headerUpper: badKey}},
		{name: "skipped", skip: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := resolvedSet{}
			cfg := middleware.KeyAuthConfig{
				AllowAnonymous: tt.allow,
				Validator: func(ctx context.Context, k string) (context.Context, bool) {
					return ctx, k == good || (k == "" && tt.anonymousOK)
				},
				Resolve: func(k string) (service.FlagSet, bool) {
					if k == good || (k == "" && tt.anonymousOK) {
						return set, true
					}

					return nil, false
				},
				Skipper: func() bool { return tt.skip },
			}
			resolving, err := middleware.NewResolvingKeyAuth(cfg)
			require.NoError(t, err)

			auth := resolving

			var gotSet service.FlagSet

			resolved := auth.Resolved(func(w http.ResponseWriter, r *http.Request, fs service.FlagSet) error {
				gotSet = fs

				newOK().ServeHTTP(w, r)

				return nil
			}, false)
			plain := auth.HTTP()(newOK())

			newReq := func() *http.Request {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, doc, nil)
				for k, v := range tt.headers {
					req.Header.Set(k, v)
				}

				return req
			}

			keyOnly := humaHandler(okDocument, auth.HumaKeyOnly())
			validated := humaHandler(okDocument, auth.Huma())

			// the huma entry that carries no context refuses and accepts as the one that does
			wantHuma := serve(validated, newReq())
			gotHuma := serve(keyOnly, newReq())

			assert.Equal(t, wantHuma.Code, gotHuma.Code)
			assert.Equal(t, wantHuma.Body.String(), gotHuma.Body.String())
			assert.Equal(t, wantHuma.Header(), gotHuma.Header())

			want := serve(plain, newReq())
			got := serve(resolved, newReq())

			assert.Equal(t, want.Code, got.Code)
			assert.Equal(t, want.Body.String(), got.Body.String())
			assert.Equal(t, want.Header(), got.Header())

			if tt.wantSet {
				assert.Equal(t, service.FlagSet(set), gotSet)
			} else {
				assert.Nil(t, gotSet)
			}
		})
	}
}

// TestNewResolvingKeyAuth_NoResolver checks that an authentication that can not hand the flag set over is refused
// when it is built.
func TestNewResolvingKeyAuth_NoResolver(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want        error
		name        string
		hasResolver bool
	}{
		{name: "no resolver", want: middleware.ErrNoResolver},
		{name: "resolver", hasResolver: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var resolve func(string) (service.FlagSet, bool)
			if tt.hasResolver {
				resolve = func(string) (service.FlagSet, bool) { return nil, true }
			}

			_, err := middleware.NewResolvingKeyAuth(middleware.KeyAuthConfig{
				Resolve: resolve, Validator: nil, Skipper: nil, AllowAnonymous: false,
			})

			require.ErrorIs(t, err, tt.want)
		})
	}
}

func (o observedContext) Header(name string) string {
	*o.reads++

	return o.humaContext.Header(name)
}

func (o observedContext) EachHeader(cb func(name, value string)) {
	*o.reads++

	o.humaContext.EachHeader(cb)
}

// TestKeyAuth_HumaEntries checks, for every huma entry, that a request that needs no authentication is given on before
// any header is read, that a request that does is read, and that the entries that carry no value of the
// authentication give the handler the very context they received (no copy of the request), plain string keys
// included.
func TestKeyAuth_HumaEntries(t *testing.T) {
	t.Parallel()

	type entry struct {
		build func(middleware.ResolvingKeyAuth) func(huma.Context, func(huma.Context))
		name  string
		// wantSameContext is whether the handler gets the context the entry received.
		wantSameContext bool
	}

	entries := []entry{
		{
			name:  "Huma",
			build: func(a middleware.ResolvingKeyAuth) func(huma.Context, func(huma.Context)) { return a.Huma() },
		},
		{
			name:            "HumaKeyOnly",
			wantSameContext: true,
			build: func(a middleware.ResolvingKeyAuth) func(huma.Context, func(huma.Context)) {
				return a.HumaKeyOnly()
			},
		},
		{
			// the validator of the tag derives the one context the handler sees: the authentication adds none
			name: "HumaKeyOnlyValidated",
			build: func(a middleware.ResolvingKeyAuth) func(huma.Context, func(huma.Context)) {
				return a.HumaKeyOnlyValidated(etag.Policy{})
			},
		},
	}

	tests := []struct {
		name         string
		key          string
		wantStatus   int
		skip         bool
		wantNoHeader bool
	}{
		{name: "skipped reads no header", key: plainKey, skip: true, wantStatus: http.StatusOK, wantNoHeader: true},
		{name: "plain string key", key: plainKey, wantStatus: http.StatusOK},
		{name: "wrong key", key: badKey, wantStatus: http.StatusUnauthorized},
	}

	for _, ent := range entries {
		for _, tt := range tests {
			t.Run(ent.name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				auth, err := middleware.NewResolvingKeyAuth(middleware.KeyAuthConfig{
					Resolve: func(k string) (service.FlagSet, bool) { return nil, k == plainKey },
					Validator: func(ctx context.Context, k string) (context.Context, bool) {
						return context.WithValue(ctx, key{}, k), k == plainKey
					},
					Skipper:        func() bool { return tt.skip },
					AllowAnonymous: false,
				})
				require.NoError(t, err)

				reads := 0

				var seen struct {
					before, after string
					readsByAuth   int
				}

				observe := func(hctx huma.Context, next func(huma.Context)) {
					seen.before = fmt.Sprintf("%p", hctx.Context())

					next(observedContext{humaContext: hctx, reads: &reads})
				}
				record := func(hctx huma.Context, next func(huma.Context)) {
					seen.after = fmt.Sprintf("%p", hctx.Context())
					seen.readsByAuth = reads

					next(hctx)
				}

				handler := humaHandler(okDocument, observe, ent.build(auth), record)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, doc, nil)
				req.Header.Set(helper.XAPIKeyHeader, tt.key)

				rec := serve(handler, req)

				assert.Equal(t, tt.wantStatus, rec.Code)

				if tt.wantNoHeader {
					assert.Zero(t, seen.readsByAuth, "a header was read for a request that needs no authentication")
				} else {
					assert.Positive(t, reads)
				}

				if tt.wantStatus == http.StatusOK && !tt.skip {
					assert.Equal(t, ent.wantSameContext, seen.before == seen.after)
				}
			})
		}
	}
}

func TestKeyAuth_MalformedLongHeaders(t *testing.T) {
	t.Parallel()

	longWithTab := strings.Repeat("x", 64) + "\tx"
	longWithCtrl := strings.Repeat("x", 64) + "\x01"
	longSpaces := strings.Repeat(" ", 64)

	tests := []struct {
		headers        map[string][]string
		name           string
		wantBody       string
		wantSeen       []string
		wantStatus     int
		allowAnonymous bool
	}{
		{
			name: "long x-api-key with tab falls back to valid bearer",
			headers: map[string][]string{
				headerUpper:                  {longWithTab},
				protocol.HeaderAuthorization: {bearerGood()},
			},
			wantStatus: http.StatusOK,
			wantSeen:   []string{good},
		},
		{
			name: "long x-api-key with control byte falls back to valid bearer",
			headers: map[string][]string{
				headerUpper:                  {longWithCtrl},
				protocol.HeaderAuthorization: {bearerGood()},
			},
			wantStatus: http.StatusOK,
			wantSeen:   []string{good},
		},
		{
			name:       "long spaces-only bearer returns invalid value refusal",
			headers:    map[string][]string{protocol.HeaderAuthorization: {bearerOf(longSpaces)}},
			wantStatus: http.StatusUnauthorized,
			wantBody:   `{"message":"invalid value in request header"}` + "\n",
		},
		{
			name:       "long spaces-only x-api-key returns missing value refusal",
			headers:    map[string][]string{headerUpper: {longSpaces}},
			wantStatus: http.StatusUnauthorized,
			wantBody:   `{"message":"missing value in request header"}` + "\n",
		},
		{
			name:           "long spaces-only x-api-key allows anonymous",
			headers:        map[string][]string{headerUpper: {longSpaces}},
			allowAnonymous: true,
			wantStatus:     http.StatusOK,
			wantSeen:       []string{""},
		},
		{
			name: "malformed long bearer falls back to second valid bearer",
			headers: map[string][]string{
				protocol.HeaderAuthorization: {bearerOf(longWithTab), bearerGood()},
			},
			wantStatus: http.StatusOK,
			wantSeen:   []string{good},
		},
	}

	for _, entry := range []string{fixtures.KindHTTP, humaName} {
		for _, tt := range tests {
			t.Run(entry+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				var seen []string

				auth := middleware.NewKeyAuth(middleware.KeyAuthConfig{
					Resolve: nil,
					Validator: func(ctx context.Context, k string) (context.Context, bool) {
						seen = append(seen, k)

						return ctx, k == good || (tt.allowAnonymous && k == "")
					},
					Skipper:        nil,
					AllowAnonymous: tt.allowAnonymous,
				})

				var handler http.Handler
				if entry == humaName {
					handler = humaHandler(okDocument, auth.Huma())
				} else {
					handler = auth.HTTP()(newOK())
				}

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, doc, nil)
				addHeaders(req, tt.headers)

				rec := serve(handler, req)

				assert.Equal(t, tt.wantStatus, rec.Code)
				assert.Equal(t, tt.wantSeen, seen)

				if tt.wantBody != "" {
					assert.Equal(t, tt.wantBody, rec.Body.String())
				}
			})
		}
	}
}

func addHeaders(req *http.Request, headers map[string][]string) {
	for k, values := range headers {
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
}
