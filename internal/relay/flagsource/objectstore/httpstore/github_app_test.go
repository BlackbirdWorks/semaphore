package httpstore_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
)

const (
	appID         = int64(4711)
	appInstall    = int64(99)
	appBodyMarker = "PLANTED-BODY-MARKER"
	appFile       = "a.yaml"
)

// appClock is the clock of a test: it moves only when the test says so.
type appClock struct {
	now atomic.Int64
}

// appEnv is a store on a fake that exchanges JWTs for installation tokens that last an hour.
type appEnv struct {
	store *httpstore.Store
	fake  *githubfake.Server
	key   *rsa.PrivateKey
	clock *appClock
	// slow, when set, makes a refusal of the exchange send its status at once and its body when release closes.
	slow      atomic.Pointer[slowAnswer]
	pem       string
	exchanged atomic.Int64
	fail      atomic.Int64
	lifetime  time.Duration
	// slowPosts counts the exchanges that reached the fake while slow was set.
	slowPosts atomic.Int64
}

// slowAnswer is a refusal whose body comes late: sent is closed when the status went out.
type slowAnswer struct {
	sent    chan struct{}
	release chan struct{}
}

func newAppClock() *appClock {
	c := &appClock{}
	c.now.Store(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC).UnixNano())

	return c
}

func (c *appClock) Now() time.Time { return time.Unix(0, c.now.Load()).UTC() }

func (c *appClock) Advance(d time.Duration) { c.now.Add(int64(d)) }

// appKey is a new private key and its PEM text, PKCS#1 or PKCS#8.
func appKey(t *testing.T, pkcs8 bool) (*rsa.PrivateKey, string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	block := &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}

	if pkcs8 {
		der, marshalErr := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, marshalErr)

		block = &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	}

	return key, string(pem.EncodeToMemory(block))
}

// handler is the fake, except that an exchange answered while slow is set sends its body late.
func (e *appEnv) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slow := e.slow.Load()
		if slow == nil || r.Method != http.MethodPost {
			e.fake.ServeHTTP(w, r)

			return
		}

		if e.slowPosts.Add(1) > 1 {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusUnauthorized)
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = http.NewResponseController(w).Flush()

		close(slow.sent)
		<-slow.release

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(strings.Repeat("x", 1000)))
	})
}

func appToken(n int64) string { return appTokenMarker() + strconv.FormatInt(n, 10) }

// issue is the fake GitHub: a token per exchange, or the failing status while fail is set.
func (e *appEnv) issue(string) (int, string) {
	count := e.exchanged.Add(1)

	if status := e.fail.Load(); status != 0 {
		return int(status), `{"message":"` + appBodyMarker + `"}`
	}

	e.fake.RequireToken(appToken(count))

	expires := e.clock.Now().Add(e.lifetime).Format(time.RFC3339)

	return 201, fmt.Sprintf(`{"token":%q,"expires_at":%q}`, appToken(count), expires)
}

func startApp(t *testing.T, prefix string, mod func(*httpstore.GitHubConfig)) *appEnv {
	t.Helper()

	env := &appEnv{clock: newAppClock(), lifetime: time.Hour, fake: githubfake.New(prefix, ghSlug, ghBranchMain)}
	env.key, env.pem = appKey(t, false)
	env.fake.Installation(appInstall, env.issue)
	env.fake.Put(appFile, []byte("flags: {}"))

	srv := httptest.NewServer(env.handler())
	t.Cleanup(srv.Close)

	cfg := &httpstore.GitHubConfig{
		RepositorySlug: ghSlug, Endpoint: srv.URL + prefix, Now: env.clock.Now,
		AppID: appID, InstallationID: appInstall, AppPrivateKey: storekit.NewSecret(env.pem),
	}

	if mod != nil {
		mod(cfg)
	}

	store, err := newGitHubStore(cfg)
	require.NoError(t, err)

	t.Cleanup(store.CloseIdleConnections)

	env.store = store

	return env
}

func (e *appEnv) get(ctx context.Context) (objectstore.Object, error) {
	obj, err := e.store.Get(ctx, objectstore.GetRequest{Key: appFile, Limit: httpLimit})
	if err != nil {
		return obj, fmt.Errorf("get: %w", err)
	}

	return obj, nil
}

func TestGitHubApp_ExchangesOnceAndReuses(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "/api/v3"} {
		t.Run("prefix "+prefix, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, prefix, nil)

			for range 2 {
				obj, err := env.get(t.Context())
				require.NoError(t, err)
				assert.Equal(t, "flags: {}", string(obj.Bytes))
			}

			require.Len(t, env.fake.Exchanges(), 1, "one exchange for three reads")

			for _, req := range env.fake.Requests() {
				assert.Equal(t, "Bearer "+appToken(1), req.Authorization)
			}
		})
	}
}

// TestGitHubApp_RevokedInstallationToken: a 401 on a read drops the cached installation token. When the exchange is
// due the read gets a new token and repeats once; inside the pause between exchanges the 401 is the answer and the
// next read, after the pause, works. GitHub is not called more than once per pause.
func TestGitHubApp_RevokedInstallationToken(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		advance       time.Duration
		wantErr       bool
		wantExchanges int
		wantAfter     int
	}{
		{name: "exchange due: a new token and one repeat", advance: 11 * time.Second, wantExchanges: 2, wantAfter: 2},
		{name: "exchange not due: the refusal, then a new token", advance: time.Second, wantErr: true,
			wantExchanges: 1, wantAfter: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)

			_, err := env.get(t.Context())
			require.NoError(t, err)

			// GitHub revokes the token it issued
			env.fake.RequireToken(appToken(1000))
			env.clock.Advance(tt.advance)

			_, err = env.get(t.Context())
			if tt.wantErr {
				require.ErrorIs(t, err, httpstore.ErrHTTPAuth)
			} else {
				require.NoError(t, err)
			}

			assert.Len(t, env.fake.Exchanges(), tt.wantExchanges)

			env.clock.Advance(11 * time.Second)

			_, err = env.get(t.Context())
			require.NoError(t, err)
			assert.Len(t, env.fake.Exchanges(), tt.wantAfter)
		})
	}
}

// TestGitHubApp_DeniedInsideThePause: a source that answers 401 to every request, not for a revoked token, keeps
// saying that it denies the read: the reads inside the pause between two exchanges return the denial, not the pause.
// GitHub is called once for the exchange and once for the refused read, however many reads follow.
func TestGitHubApp_DeniedInsideThePause(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		reads        int
		wantRequests int
	}{
		{name: "one read in the pause", reads: 1, wantRequests: 2},
		{name: "two reads in the pause", reads: 2, wantRequests: 2},
		{name: "twenty reads in the pause", reads: 20, wantRequests: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)

			_, err := env.get(t.Context())
			require.NoError(t, err)

			// every later request is refused, with any token
			env.fake.RequireToken(appToken(1000))
			env.clock.Advance(time.Second)

			for range tt.reads {
				_, err = env.get(t.Context())
				require.ErrorIs(t, err, httpstore.ErrHTTPAuth)
				require.NotErrorIs(t, err, httpstore.ErrGitHubAppExchange)

				var fetch *objectstore.FetchError

				require.ErrorAs(t, err, &fetch)
				assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
				assert.NotContains(t, err.Error(), appToken(1))
			}

			assert.Len(t, env.fake.Exchanges(), 1, "one exchange for the whole pause")
			assert.Len(t, env.fake.Requests(), tt.wantRequests, "only the refused read reached the server")
		})
	}
}

func TestGitHubApp_JWT(t *testing.T) {
	t.Parallel()

	for _, pkcs8 := range []bool{false, true} {
		t.Run("pkcs8 "+strconv.FormatBool(pkcs8), func(t *testing.T) {
			t.Parallel()

			var key *rsa.PrivateKey

			env := startApp(t, "", func(c *httpstore.GitHubConfig) {
				var text string

				key, text = appKey(t, pkcs8)
				c.AppPrivateKey = storekit.NewSecret(text)
			})
			env.key = key

			_, err := env.get(t.Context())
			require.NoError(t, err)

			sent := env.fake.Exchanges()
			require.Len(t, sent, 1)

			claims := jwt.MapClaims{}

			parsed, err := jwt.ParseWithClaims(
				sent[0],
				&claims,
				func(*jwt.Token) (any, error) { return &key.PublicKey, nil },
				jwt.WithValidMethods([]string{"RS256"}),
				jwt.WithTimeFunc(env.clock.Now),
			)
			require.NoError(t, err)
			assert.True(t, parsed.Valid)
			assert.InDelta(t, float64(appID), claims["iss"], 0, "iss is a number, as GO Feature Flag sends it")

			payload, err := base64.RawURLEncoding.DecodeString(strings.Split(sent[0], ".")[1])
			require.NoError(t, err)
			assert.Contains(t, string(payload), `"iss":`+strconv.FormatInt(appID, 10)+"}", "the JSON type of iss")

			issuedAt, err := claims.GetIssuedAt()
			require.NoError(t, err)
			assert.Equal(t, env.clock.Now().Add(-time.Minute).Unix(), issuedAt.Unix(), "iat is backdated by a minute")

			expiresAt, err := claims.GetExpirationTime()
			require.NoError(t, err)
			assert.Equal(t, env.clock.Now().Add(9*time.Minute).Unix(), expiresAt.Unix(), "exp is within 10 minutes")
		})
	}
}

func TestGitHubApp_RefreshesBeforeExpiry(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.clock.Advance(54 * time.Minute)

	_, err = env.get(t.Context())
	require.NoError(t, err)
	assert.Len(t, env.fake.Exchanges(), 1, "the token has more than the margin left")

	env.clock.Advance(2 * time.Minute)

	_, err = env.get(t.Context())
	require.NoError(t, err)
	require.Len(t, env.fake.Exchanges(), 2, "the token is renewed in the margin before it expires")

	reqs := env.fake.Requests()
	assert.Equal(t, "Bearer "+appToken(2), reqs[len(reqs)-1].Authorization)
}

func TestGitHubApp_SingleFlight(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)

	var wg sync.WaitGroup

	errs := make(chan error, 50)

	for range 50 {
		wg.Go(func() {
			_, err := env.get(t.Context())
			errs <- err
		})
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	assert.Len(t, env.fake.Exchanges(), 1, "50 concurrent reads, one exchange")

	env.clock.Advance(56 * time.Minute)

	for range 50 {
		wg.Go(func() {
			_, err := env.get(t.Context())
			assert.NoError(t, err)
		})
	}

	wg.Wait()
	assert.Len(t, env.fake.Exchanges(), 2, "50 concurrent reads in the margin, one renewal")
}

func TestGitHubApp_FailedRefresh(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)

	_, err := env.get(t.Context())
	require.NoError(t, err)

	env.clock.Advance(56 * time.Minute)
	env.fail.Store(500)

	// the renewal fails: the token that is still valid is used, and the exchange is not tried at every read
	for range 3 {
		_, err = env.get(t.Context())
		require.NoError(t, err)
	}

	assert.Len(t, env.fake.Exchanges(), 2)

	env.clock.Advance(11 * time.Second)

	_, err = env.get(t.Context())
	require.NoError(t, err)
	assert.Len(t, env.fake.Exchanges(), 3, "tried again after the wait")

	// the token expires while the exchange keeps failing
	env.clock.Advance(5 * time.Minute)

	_, err = env.get(t.Context())
	require.Error(t, err)

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable, "an expired token with a failing exchange is a retryable error")
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	require.ErrorIs(t, err, httpstore.ErrGitHubAppExchange)

	// the exchange works again
	env.fail.Store(0)
	env.clock.Advance(11 * time.Second)

	_, err = env.get(t.Context())
	require.NoError(t, err)
}

func TestGitHubApp_ExchangeErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header     [2]string
		name       string
		wantReason string
		status     int
		retryable  bool
	}{
		{
			name: "403 with no request left", status: 403, header: [2]string{"X-RateLimit-Remaining", "0"},
			wantReason: objectstore.ReasonError, retryable: true,
		},
		{
			name: "403 with a wait", status: 403, header: [2]string{"Retry-After", "30"},
			wantReason: objectstore.ReasonError, retryable: true,
		},
		{
			name: "403 with requests left", status: 403, header: [2]string{"X-RateLimit-Remaining", "4000"},
			wantReason: objectstore.ReasonDenied,
		},
		{name: "401", status: 401, wantReason: objectstore.ReasonDenied},
		{name: "403", status: 403, wantReason: objectstore.ReasonDenied},
		{name: "404 installation", status: 404, wantReason: objectstore.ReasonDenied},
		{name: "429", status: 429, wantReason: objectstore.ReasonError, retryable: true},
		{name: "502", status: 502, wantReason: objectstore.ReasonError, retryable: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)
			env.fail.Store(int64(tt.status))

			if tt.header[0] != "" {
				env.fake.ExchangeHeader(tt.header[0], tt.header[1])
			}

			_, err := env.get(t.Context())

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			require.ErrorIs(t, err, httpstore.ErrGitHubAppExchange)
			assert.Equal(t, tt.header[0] != "" && tt.retryable || tt.status == 429, fetch.Throttled)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.Equal(t, tt.retryable, fetch.Retryable)
			assert.Contains(t, err.Error(), strconv.Itoa(tt.status))
			assert.Empty(t, env.fake.Requests(), "no contents request without a token")
		})
	}
}

func TestGitHubApp_ExchangeAnswerShapes(t *testing.T) {
	t.Parallel()

	const expires = `"expires_at":"2099-01-01T00:00:00Z"`

	token := `"token":"` + appToken(1) + `"`

	bodies := map[string]string{
		"extra members": `{"a":{"b":[1,{"c":null}]},` + token + `,"permissions":{"contents":"read"},` +
			expires + `,"z":1}`,
		"other order":        `{` + expires + `,` + token + `}`,
		"extra first":        `{"repository_selection":"all",` + expires + `,` + token + `}`,
		"repeated member":    `{"token":"old",` + token + `,` + expires + `}`,
		"unrelated spelling": `{"Token":"x",` + token + `,` + expires + `}`,
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)
			env.fake.Installation(appInstall, func(string) (int, string) {
				env.fake.RequireToken(appToken(1))

				return 201, body
			})

			obj, err := env.get(t.Context())
			require.NoError(t, err)
			assert.Equal(t, "flags: {}", string(obj.Bytes))
		})
	}
}

func TestGitHubApp_ExchangeAnswerNotAToken(t *testing.T) {
	t.Parallel()

	bodies := map[string]string{
		"too large":                      `{"token":"` + strings.Repeat("a", 70<<10) + `"}`,
		"not json":                       "<html>" + appBodyMarker + "</html>",
		"no token":                       `{"expires_at":"2099-01-01T00:00:00Z"}`,
		"no expiry":                      `{"token":"x"}`,
		"expired already":                `{"token":"x","expires_at":"2001-01-01T00:00:00Z"}`,
		"a header injected":              `{"token":"a\r\nX-Evil: 1","expires_at":"2099-01-01T00:00:00Z"}`,
		"padded":                         `{"token":" x","expires_at":"2099-01-01T00:00:00Z"}`,
		"expiry not a time":              `{"token":"x","expires_at":"tomorrow"}`,
		"expiry not text":                `{"token":"x","expires_at":4102444800}`,
		"token not text":                 `{"token":["x"],"expires_at":"2099-01-01T00:00:00Z"}`,
		"not an object":                  `["token","expires_at"]`,
		"data after":                     `{"token":"x","expires_at":"2099-01-01T00:00:00Z"} {}`,
		"cut short":                      `{"token":"x","expires_at":`,
		"token repeated, last not text":  `{"token":"x","token":5,"expires_at":"2099-01-01T00:00:00Z"}`,
		"expiry repeated, last not text": `{"token":"x","expires_at":"2099-01-01T00:00:00Z","expires_at":null}`,
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)
			env.fake.Installation(appInstall, func(string) (int, string) { return 201, body })

			_, err := env.get(t.Context())

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			require.ErrorIs(t, err, httpstore.ErrGitHubAppExchange)
			assert.True(t, fetch.Retryable)
			assert.NotContains(t, err.Error(), appBodyMarker)
		})
	}
}

func TestGitHubConfig_StoreConfig_App(t *testing.T) {
	t.Parallel()

	_, key := appKey(t, false)
	secret := storekit.NewSecret(key)

	tests := []struct {
		wantErr error
		name    string
		cfg     httpstore.GitHubConfig
	}{
		{name: "the whole App", cfg: httpstore.GitHubConfig{AppID: 1, InstallationID: 2, AppPrivateKey: secret}},
		{
			name: "token and App", wantErr: httpstore.ErrGitHubAuth,
			cfg: httpstore.GitHubConfig{
				AppID: 1, InstallationID: 2, AppPrivateKey: secret, Token: storekit.NewSecret("t"),
			},
		},
		{
			name: "no app id", wantErr: httpstore.ErrGitHubAuth,
			cfg: httpstore.GitHubConfig{InstallationID: 2, AppPrivateKey: secret},
		},
		{
			name: "no installation", wantErr: httpstore.ErrGitHubAuth,
			cfg: httpstore.GitHubConfig{AppID: 1, AppPrivateKey: secret},
		},
		{name: "no key", wantErr: httpstore.ErrGitHubAuth, cfg: httpstore.GitHubConfig{AppID: 1, InstallationID: 2}},
		{name: "only a key", wantErr: httpstore.ErrGitHubAuth, cfg: httpstore.GitHubConfig{AppPrivateKey: secret}},
		{
			name:    "a key that is no PEM",
			wantErr: httpstore.ErrGitHubAppKey,
			cfg: httpstore.GitHubConfig{
				AppID:          1,
				InstallationID: 2,
				AppPrivateKey:  storekit.NewSecret(testsecret.Decode("UExBTlRFRC1OT1QtQS1LRVk=")),
			},
		},
		{
			name: "a PEM that is no key", wantErr: httpstore.ErrGitHubAppKey,
			cfg: httpstore.GitHubConfig{
				AppID:          1,
				InstallationID: 2,
				AppPrivateKey: storekit.NewSecret(
					string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("x")})),
				),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.cfg.RepositorySlug = ghSlug

			store, err := newGitHubStore(&tt.cfg)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), "PLANTED")
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			store.CloseIdleConnections()
		})
	}
}

func TestGitHubApp_PKCS8ThatIsNotRSA(t *testing.T) {
	t.Parallel()

	// an EC key in PKCS#8 form is no App key
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(ec)
	require.NoError(t, err)

	cfg := &httpstore.GitHubConfig{
		RepositorySlug: ghSlug, AppID: 1, InstallationID: 2,
		AppPrivateKey: storekit.NewSecret(string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))),
	}

	_, err = newGitHubStore(cfg)
	require.ErrorIs(t, err, httpstore.ErrGitHubAppKey)
}

// Neither the private key, the JWT nor the installation token is in an error, a log, a dump or a span, on every error
// path; the exchange has a client span below the span of the pass.
func TestGitHubApp_NeverShowsSecrets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup func(env *appEnv)
		step  func(env *appEnv)
		name  string
	}{
		{name: "a good exchange", setup: func(*appEnv) {}},
		{name: "401 at the exchange", setup: func(e *appEnv) { e.fail.Store(401) }},
		{name: "404 installation", setup: func(e *appEnv) { e.fail.Store(404) }},
		{
			name: "malformed answer",
			setup: func(e *appEnv) {
				e.fake.Installation(
					appInstall,
					func(string) (int, string) { return 201, appTokenMarker() + "{" + appBodyMarker },
				)
			},
		},
		{
			name:  "expired token and failing refresh",
			setup: func(*appEnv) {},
			step: func(e *appEnv) {
				e.fail.Store(500)
				e.clock.Advance(2 * time.Hour)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			var cfg *httpstore.GitHubConfig

			env := startApp(t, "", func(c *httpstore.GitHubConfig) {
				c.Tracing = tracing.New(provider, nil, nil)
				cfg = c
			})

			ctx, pass := provider.Tracer("test").Start(t.Context(), "pass")

			tt.setup(env)

			errs := []error{getErr(ctx, env)}

			if tt.step != nil {
				// the first read took a token; the step breaks the refresh
				tt.step(env)

				errs = append(errs, getErr(ctx, env))
			}

			pass.End()

			outputs := printedOutputs(ctx, env, cfg, errs)

			maps.Copy(outputs, spanTexts(sink))

			for name, out := range outputs {
				for marker, value := range secretMarkers(env) {
					assert.NotContains(t, out, value, name+" holds the "+marker)
				}
			}

			assertExchangeSpanUnderPass(t, sink)
		})
	}
}

func getErr(ctx context.Context, env *appEnv) error {
	_, err := env.get(ctx)

	return err
}

// printedOutputs is every text the store, its setting and the errors print, and a log line that holds them.
func printedOutputs(ctx context.Context, env *appEnv, cfg *httpstore.GitHubConfig, errs []error) map[string]string {
	var logged bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logged, nil))
	outputs := map[string]string{
		"store dump": fmt.Sprintf("%v %+v %#v %s", env.store, env.store, env.store, env.store),
		"cfg dump":   fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg),
	}

	for i, err := range errs {
		if err != nil {
			logger.LogAttrs(ctx, slog.LevelWarn, "the pass failed", slog.Any("err", err))

			outputs["error "+strconv.Itoa(i)] = err.Error() + fmt.Sprintf("%+v", err)
		}
	}

	// the store setting holds the source of the installation tokens
	settings, err := cfg.StoreConfig()
	if err == nil {
		outputs["settings dump"] = fmt.Sprintf("%v %+v %#v", settings, settings, settings)

		logger.LogAttrs(ctx, slog.LevelInfo, "settings", slog.Any("settings", settings))
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "setting", slog.Any("cfg", cfg), slog.Any("store", env.store))

	outputs["log"] = logged.String()

	return outputs
}

// spanTexts is every attribute, event and status text of the recorded spans.
func spanTexts(sink *tracetest.SpanRecorder) map[string]string {
	outputs := map[string]string{}

	for _, span := range sink.Ended() {
		for _, kv := range span.Attributes() {
			outputs["span "+span.Name()+" "+string(kv.Key)] = kv.Value.String()
		}

		for _, ev := range span.Events() {
			outputs["event "+ev.Name] = ev.Name

			for _, kv := range ev.Attributes {
				outputs["event "+string(kv.Key)] = kv.Value.String()
			}
		}

		outputs["status "+span.Name()] = span.Status().Description
	}

	return outputs
}

// secretMarkers are the literal texts that must never appear: the token, the JWTs sent and each line of the key.
func secretMarkers(env *appEnv) map[string]string {
	markers := map[string]string{"token": appTokenMarker(), "body": appBodyMarker}

	for i, jwtText := range env.fake.Exchanges() {
		markers["jwt "+strconv.Itoa(i)] = jwtText
	}

	for i, line := range strings.Split(env.pem, "\n") {
		if len(line) > 20 && !strings.HasPrefix(line, "-----") {
			markers["key line "+strconv.Itoa(i)] = line
		}
	}

	return markers
}

// assertExchangeSpanUnderPass checks that the span of the exchange request has the pass span as its parent.
func assertExchangeSpanUnderPass(t *testing.T, sink *tracetest.SpanRecorder) {
	t.Helper()

	var passID string

	var posts int

	var names []string

	for _, span := range sink.Ended() {
		if span.Name() == "pass" {
			passID = span.SpanContext().SpanID().String()
		}
	}

	require.NotEmpty(t, passID)

	for _, span := range sink.Ended() {
		if span.Name() == "pass" {
			continue
		}

		names = append(names, span.Name())

		assert.Equal(t, passID, span.Parent().SpanID().String(), "every request is below the span of the pass")

		if span.SpanKind() == trace.SpanKindClient && span.Name() == "POST" {
			posts++
		}
	}

	assert.NotZero(t, posts, "the exchange has a client span, got %v", names)
}

// A failed first exchange is answered again at once, without a new exchange, until the wait is over.
func TestGitHubApp_FailedFirstExchangeIsNotRepeatedAtOnce(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)
	env.fail.Store(401)

	_, first := env.get(t.Context())
	require.ErrorIs(t, first, httpstore.ErrGitHubAppExchange)

	_, second := env.get(t.Context())
	require.ErrorIs(t, second, httpstore.ErrGitHubAppExchange)
	assert.Len(t, env.fake.Exchanges(), 1, "one exchange for two reads")

	env.clock.Advance(11 * time.Second)
	env.fail.Store(0)

	_, err := env.get(t.Context())
	require.NoError(t, err)
	assert.Len(t, env.fake.Exchanges(), 2)
}

// A waiter of a failed flight receives the failure of that flight, also when the body of the refusal ends after the
// retry interval: the interval starts when the flight ends, so no second exchange starts for the waiter.
func TestGitHubApp_WaiterOfASlowRefusalReceivesIt(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)
	slow := &slowAnswer{sent: make(chan struct{}), release: make(chan struct{})}
	env.slow.Store(slow)

	results := make(chan error, 2)

	go func() {
		_, err := env.get(t.Context())
		results <- err
	}()

	<-slow.sent

	go func() {
		_, err := env.get(t.Context())
		results <- err
	}()

	// the retry interval is over before the body of the refusal ends
	env.clock.Advance(11 * time.Second)
	close(slow.release)

	for range 2 {
		require.ErrorIs(t, <-results, httpstore.ErrGitHubAppExchange)
	}

	assert.Equal(t, int64(1), env.slowPosts.Load(), "one exchange: the waiter did not start another")
}

// hungExchange makes the exchange of the fake wait until release is closed, then answer as a good one. entered is
// closed when the first exchange request arrived.
func hungExchange(t *testing.T, env *appEnv) (<-chan struct{}, func()) {
	t.Helper()

	entered, out := make(chan struct{}), make(chan struct{})

	var once sync.Once

	env.fake.Installation(appInstall, func(jwtText string) (int, string) {
		once.Do(func() { close(entered) })
		<-out

		return env.issue(jwtText)
	})

	var done sync.Once

	t.Cleanup(func() { done.Do(func() { close(out) }) })

	return entered, func() { done.Do(func() { close(out) }) }
}

// A caller whose context ends while the exchange hangs returns at once, with an interrupted error; the callers that
// wait go on, and get the token when the exchange ends. One exchange serves them all.
func TestGitHubApp_WaitersLeaveWithTheirContext(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)
	entered, release := hungExchange(t, env)

	var wg sync.WaitGroup

	results := make(chan error, 4)

	for range 4 {
		wg.Go(func() {
			_, err := env.get(t.Context())
			results <- err
		})
	}

	<-entered

	ctx, cancel := context.WithCancel(t.Context())
	leaver := make(chan error, 1)

	go func() {
		_, err := env.get(ctx)
		leaver <- err
	}()

	cancel()

	// the exchange still hangs: the caller is back anyway
	err := <-leaver

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable)
	assert.Empty(t, env.fake.Requests(), "no content request yet")

	release()
	wg.Wait()
	close(results)

	for err := range results {
		require.NoError(t, err)
	}

	assert.Len(t, env.fake.Exchanges(), 1, "one exchange for all callers")
}

// The caller that started the exchange leaves: the exchange goes on for the others.
func TestGitHubApp_FirstCallerLeaves(t *testing.T) {
	t.Parallel()

	env := startApp(t, "", nil)
	entered, release := hungExchange(t, env)

	first, cancel := context.WithCancel(t.Context())
	firstDone := make(chan error, 1)

	go func() {
		_, err := env.get(first)
		firstDone <- err
	}()

	<-entered

	other := make(chan error, 1)

	go func() {
		_, err := env.get(t.Context())
		other <- err
	}()

	cancel()
	require.Error(t, <-firstDone)

	release()
	require.NoError(t, <-other)
	assert.Len(t, env.fake.Exchanges(), 1, "the exchange was not cancelled with its first caller")
}

// A token that lives only seconds is not exchanged at every read, and one that has ended gives a retryable error until
// the next exchange is due. A far-future expiry is capped, so that the token is still renewed.
func TestGitHubApp_FloorAndCap(t *testing.T) {
	t.Parallel()

	t.Run("a token of two seconds", func(t *testing.T) {
		t.Parallel()

		env := startApp(t, "", nil)
		env.lifetime = 2 * time.Second

		for range 2 {
			_, err := env.get(t.Context())
			require.NoError(t, err)

			env.clock.Advance(1500 * time.Millisecond)
		}

		assert.Len(t, env.fake.Exchanges(), 1, "the read at 1.5 seconds is in the margin, and no exchange is due")
	})

	t.Run("an ended token before the floor", func(t *testing.T) {
		t.Parallel()

		env := startApp(t, "", nil)
		env.lifetime = 2 * time.Second

		_, err := env.get(t.Context())
		require.NoError(t, err)

		env.clock.Advance(3 * time.Second)

		_, err = env.get(t.Context())

		var fetch *objectstore.FetchError

		require.ErrorAs(t, err, &fetch)
		assert.True(t, fetch.Retryable)
		assert.Len(t, env.fake.Exchanges(), 1)

		env.clock.Advance(8 * time.Second)

		_, err = env.get(t.Context())
		require.NoError(t, err)
		assert.Len(t, env.fake.Exchanges(), 2, "the next exchange after the floor")
	})

	t.Run("an expiry in the year 2125", func(t *testing.T) {
		t.Parallel()

		env := startApp(t, "", nil)
		env.lifetime = 100 * 365 * 24 * time.Hour

		_, err := env.get(t.Context())
		require.NoError(t, err)

		env.clock.Advance(64 * time.Minute)

		_, err = env.get(t.Context())
		require.NoError(t, err)
		assert.Len(t, env.fake.Exchanges(), 1)

		env.clock.Advance(2 * time.Minute)

		_, err = env.get(t.Context())
		require.NoError(t, err)
		assert.Len(t, env.fake.Exchanges(), 2, "the token is renewed at the cap, not at the far-future time")
	})
}

// The exchange of a GitHub that cannot be reached is a retryable transport error.
func TestGitHubApp_ExchangeUnreachable(t *testing.T) {
	t.Parallel()

	endpoint := "http://" + cutoff.Address(t)

	_, key := appKey(t, false)
	store, err := newGitHubStore(&httpstore.GitHubConfig{
		RepositorySlug: ghSlug, Endpoint: endpoint, AppID: appID, InstallationID: appInstall,
		AppPrivateKey: storekit.NewSecret(key),
	})
	require.NoError(t, err)

	t.Cleanup(store.CloseIdleConnections)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: appFile, Limit: httpLimit})

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable)
}

// A caller that owns the credential sets Config.Authorize: its value is sent, and an error that is no fetch error is a
// retryable one.
func TestStore_Authorize(t *testing.T) {
	t.Parallel()

	log := &httpLog{}
	srv := httptest.NewServer(logged(log, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("x"))
	})))
	t.Cleanup(srv.Close)

	fail := &atomic.Bool{}
	errPlanned := io.ErrUnexpectedEOF

	store, err := httpstore.New(&httpstore.Config{
		BaseURL: srv.URL,
		Authorize: func(context.Context, *http.Client) (string, error) {
			if fail.Load() {
				return "", errPlanned
			}

			return "Bearer " + testsecret.Decode("cGxhbm5lZA=="), nil
		},
	})
	require.NoError(t, err)

	t.Cleanup(store.CloseIdleConnections)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "a", Limit: httpLimit})
	require.NoError(t, err)
	assert.Equal(t, "Bearer "+testsecret.Decode("cGxhbm5lZA=="), log.all()[0].header.Get(headerAuth))

	fail.Store(true)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "a", Limit: httpLimit})

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	require.ErrorIs(t, err, errPlanned)
	assert.True(t, fetch.Retryable)
	assert.Equal(t, 1, log.count(), "no request without the credential")
}

// TestStore_Reject: a 401 tells the credential source which value was refused, and the request is repeated once, only
// when the source returns another value.
func TestStore_Reject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantRequests int
		renews       bool
		wantErr      bool
	}{
		{name: "a new credential: repeated once", renews: true, wantRequests: 2},
		{name: "the same credential: the refusal", renews: false, wantRequests: 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := &httpLog{}
			srv := httptest.NewServer(logged(log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(headerAuth) != "Bearer new" {
					w.WriteHeader(http.StatusUnauthorized)

					return
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte("x"))
			})))
			t.Cleanup(srv.Close)

			var (
				mu       sync.Mutex
				current  = "Bearer old"
				rejected []string
			)

			store, err := httpstore.New(&httpstore.Config{
				BaseURL: srv.URL,
				Authorize: func(context.Context, *http.Client) (string, error) {
					mu.Lock()
					defer mu.Unlock()

					return current, nil
				},
				Reject: func(auth string) {
					mu.Lock()
					defer mu.Unlock()

					rejected = append(rejected, auth)

					if tt.renews {
						current = "Bearer new"
					}
				},
			})
			require.NoError(t, err)

			t.Cleanup(store.CloseIdleConnections)

			_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "a", Limit: httpLimit})
			if tt.wantErr {
				require.ErrorIs(t, err, httpstore.ErrHTTPAuth)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantRequests, log.count())
			assert.Equal(t, []string{"Bearer old"}, rejected)
		})
	}
}

// The headers of a store, which carry the credential, print as a count in a log record.
func TestHTTPHeaders_LogValue(t *testing.T) {
	t.Parallel()

	var logged bytes.Buffer

	slog.New(slog.NewJSONHandler(&logged, nil)).LogAttrs(
		t.Context(),
		slog.LevelInfo, "setting", slog.Any("headers", httpstore.HTTPHeaders{headerAuth: "Bearer " + appTokenMarker()}),
	)

	assert.NotContains(t, logged.String(), appTokenMarker())
	assert.Contains(t, logged.String(), "headers")
}

// The source of the installation tokens holds the key and the token, and prints neither, in any verb, log or encoding.
func TestGitHubAppTokens_NeverPrints(t *testing.T) {
	t.Parallel()

	env := &appEnv{clock: newAppClock(), lifetime: time.Hour, fake: githubfake.New("", ghSlug, ghBranchMain)}
	_, env.pem = appKey(t, false)
	env.fake.Installation(appInstall, env.issue)

	srv := httptest.NewServer(env.fake)
	t.Cleanup(srv.Close)

	tokens, err := httpstore.NewGitHubAppTokens(
		httpstore.GitHubAppConfig{
			Endpoint:       srv.URL,
			PrivateKey:     storekit.NewSecret(env.pem),
			AppID:          appID,
			InstallationID: appInstall,
		}, httpstore.WithClock(env.clock.Now))
	require.NoError(t, err)

	auth, err := tokens.Authorize(t.Context(), srv.Client())
	require.NoError(t, err)
	require.Equal(t, "Bearer "+appToken(1), auth, "the token is held")

	// a type with no exported field is refused by the encoder: nothing is written
	_, err = json.Marshal(tokens, jsonkit.Wire())
	require.Error(t, err)

	asYAML, err := yaml.Marshal(tokens)
	require.NoError(t, err)

	var logged bytes.Buffer

	slog.New(slog.NewJSONHandler(&logged, nil)).
		LogAttrs(t.Context(), slog.LevelInfo, "tokens", slog.Any("tokens", tokens))
	slog.New(slog.NewTextHandler(&logged, nil)).
		LogAttrs(t.Context(), slog.LevelInfo, "tokens", slog.Any("tokens", tokens))

	for name, out := range map[string]string{
		"verbs": fmt.Sprintf("%v %+v %#v %s", tokens, tokens, tokens, tokens),
		"yaml":  string(asYAML), "log lines": logged.String(),
	} {
		assert.NotContains(t, out, appTokenMarker(), name)
		assert.NotContains(t, out, "PRIVATE KEY", name)

		for marker := range secretMarkers(env) {
			if strings.HasPrefix(marker, "key line") {
				assert.NotContains(t, out, secretMarkers(env)[marker], name)
			}
		}
	}
}

func TestNewGitHubAppTokens_Endpoint(t *testing.T) {
	t.Parallel()

	_, key := appKey(t, false)

	_, err := httpstore.NewGitHubAppTokens(httpstore.GitHubAppConfig{
		Endpoint:       "https://host:bad/x",
		PrivateKey:     storekit.NewSecret(key),
		AppID:          appID,
		InstallationID: appInstall,
	})
	require.ErrorIs(t, err, httpstore.ErrGitHubAuth)
	assert.NotContains(t, err.Error(), "PRIVATE KEY")

	tokens, err := httpstore.NewGitHubAppTokens(httpstore.GitHubAppConfig{
		Endpoint:       "https://api.github.com",
		PrivateKey:     storekit.NewSecret(key),
		AppID:          appID,
		InstallationID: appInstall,
	})
	require.NoError(t, err)
	assert.Equal(t, "githubAppTokens{[redacted]}", fmt.Sprint(tokens))
}

func appTokenMarker() string {
	return testsecret.Decode("Z2hzX1BMQU5URUQtSU5TVEFMTEFUSU9OLVRPS0VOLQ==")
}

// No exchange starts before the time that GitHub asked for, however long: a read meanwhile is told what is left.
func TestGitHubAppTokens_Authorize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		status        int
		advance       time.Duration
		wantLeft      time.Duration
		wantExchanges int
		wantHeld      bool
	}{
		{
			name: "throttled, inside the wait", status: http.StatusTooManyRequests, advance: 6 * time.Minute,
			wantLeft: 14 * time.Minute, wantExchanges: 1, wantHeld: true,
		},
		{
			name: "unavailable, inside the wait", status: http.StatusServiceUnavailable, advance: 19 * time.Minute,
			wantLeft: time.Minute, wantExchanges: 1, wantHeld: true,
		},
		{
			name: "after the wait", status: http.StatusTooManyRequests, advance: 20 * time.Minute,
			wantLeft: 20 * time.Minute, wantExchanges: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)
			env.fail.Store(int64(tt.status))
			env.fake.ExchangeHeader("Retry-After", "1200")

			_, err := env.get(t.Context())
			require.Error(t, err)

			env.clock.Advance(tt.advance)

			_, err = env.get(t.Context())

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, tt.wantLeft, fetch.RetryAfter)
			assert.Equal(t, tt.wantHeld, fetch.Held)
			assert.Equal(t, tt.wantHeld, errors.Is(err, httpstore.ErrHTTPThrottled), "%v", err)
			assert.Len(t, env.fake.Exchanges(), tt.wantExchanges)
		})
	}
}

// A renewal that is throttled with a wait holds the reads of the connection, though the token that was held is still
// valid; a renewal that fails in another way, or asks no wait, leaves them with that token.
func TestGitHubAppTokens_AskedWait(t *testing.T) {
	t.Parallel()

	const reset = 3 * time.Minute

	tests := []struct {
		name       string
		retryAfter string
		remaining  string
		reset      time.Duration // from the renewal; zero sends no reset time
		status     int
		wantHeld   bool
		wantReads  int
		wantLeft   time.Duration // of a held row
	}{
		{
			name: "429", status: http.StatusTooManyRequests, retryAfter: "120", wantHeld: true, wantReads: 1,
			wantLeft: 2 * time.Minute,
		},
		{
			name: "503", status: http.StatusServiceUnavailable, retryAfter: "120", wantHeld: true, wantReads: 1,
			wantLeft: 2 * time.Minute,
		},
		{
			name: "403 with a reset time only", status: http.StatusForbidden, remaining: "0", reset: reset,
			wantHeld: true, wantReads: 1, wantLeft: reset,
		},
		{
			name: "429 with a reset time and no count", status: http.StatusTooManyRequests, reset: reset,
			wantHeld: true, wantReads: 1, wantLeft: reset,
		},
		{
			name: "403 with a reset time in the past", status: http.StatusForbidden, remaining: "0",
			reset: -time.Minute, wantReads: 3,
		},
		{
			name: "403 with the reset later than the wait", status: http.StatusForbidden, remaining: "0",
			retryAfter: "120", reset: reset, wantHeld: true, wantReads: 1, wantLeft: reset,
		},
		{
			name: "403 with the wait later than the reset", status: http.StatusForbidden, remaining: "0",
			retryAfter: "240", reset: reset, wantHeld: true, wantReads: 1, wantLeft: 4 * time.Minute,
		},
		{
			name: "429 with requests left takes no reset time", status: http.StatusTooManyRequests, remaining: "7",
			reset: reset, wantReads: 3,
		},
		{name: "500 asks no hold", status: http.StatusInternalServerError, retryAfter: "120", wantReads: 3},
		{name: "503 that asks no wait", status: http.StatusServiceUnavailable, wantReads: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := startApp(t, "", nil)

			_, err := env.get(t.Context())
			require.NoError(t, err)

			env.fail.Store(int64(tt.status))

			if tt.retryAfter != "" {
				env.fake.ExchangeHeader("Retry-After", tt.retryAfter)
			}

			env.clock.Advance(56 * time.Minute) // inside the renewal margin of the token

			if tt.remaining != "" {
				env.fake.ExchangeHeader("X-RateLimit-Remaining", tt.remaining)
			}

			if tt.reset != 0 {
				atSec := env.clock.Now().Add(tt.reset).Unix()
				env.fake.ExchangeHeader("X-RateLimit-Reset", strconv.FormatInt(atSec, 10))
			}

			for range 2 {
				_, err = env.get(t.Context())
				assert.Equal(t, tt.wantHeld, errors.Is(err, httpstore.ErrHTTPThrottled), "%v", err)
			}

			assert.Len(t, env.fake.Requests(), tt.wantReads)
			assert.Len(t, env.fake.Exchanges(), 2)

			if !tt.wantHeld {
				return
			}

			// the hold ends at the time that was asked for, not before
			env.clock.Advance(tt.wantLeft - time.Nanosecond)

			_, err = env.get(t.Context())
			require.ErrorIs(t, err, httpstore.ErrHTTPThrottled)

			env.fail.Store(0)
			env.clock.Advance(time.Nanosecond)

			_, err = env.get(t.Context())
			require.NotErrorIs(t, err, httpstore.ErrHTTPThrottled)
		})
	}
}
