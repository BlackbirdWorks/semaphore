package httpstore_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strconv"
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

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
)

const (
	appID          = int64(4711)
	appInstall     = int64(99)
	appTokenMarker = "ghs_PLANTED-INSTALLATION-TOKEN-"
	appBodyMarker  = "PLANTED-BODY-MARKER"
	appFile        = "a.yaml"
)

// appClock is the clock of a test: it moves only when the test says so.
type appClock struct {
	now atomic.Int64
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

// appEnv is a store on a fake that exchanges JWTs for installation tokens that last an hour.
type appEnv struct {
	store     *httpstore.Store
	fake      *githubfake.Server
	key       *rsa.PrivateKey
	pem       string
	clock     *appClock
	exchanged atomic.Int64
	fail      atomic.Int64
	lifetime  time.Duration
}

func (e *appEnv) token(n int64) string { return appTokenMarker + strconv.FormatInt(n, 10) }

// issue is the fake GitHub: a token per exchange, or the failing status while fail is set.
func (e *appEnv) issue(string) (int, string) {
	n := e.exchanged.Add(1)

	if status := e.fail.Load(); status != 0 {
		return int(status), `{"message":"` + appBodyMarker + `"}`
	}

	e.fake.RequireToken(e.token(n))

	return 201, fmt.Sprintf(`{"token":%q,"expires_at":%q}`, e.token(n), e.clock.Now().Add(e.lifetime).Format(time.RFC3339))
}

func startApp(t *testing.T, prefix string, mod func(*httpstore.GitHubConfig)) *appEnv {
	t.Helper()

	env := &appEnv{clock: newAppClock(), lifetime: time.Hour, fake: githubfake.New(prefix, ghSlug, ghBranchMain)}
	env.key, env.pem = appKey(t, false)
	env.fake.Installation(appInstall, env.issue)
	env.fake.Put(appFile, []byte("flags: {}"))

	srv := httptest.NewServer(env.fake)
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

			for range 3 {
				obj, err := env.get(t.Context())
				require.NoError(t, err)
				assert.Equal(t, "flags: {}", string(obj.Bytes))
			}

			require.Len(t, env.fake.Exchanges(), 1, "one exchange for three reads")

			for _, req := range env.fake.Requests() {
				assert.Equal(t, "Bearer "+env.token(1), req.Authorization)
			}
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

			var claims jwt.RegisteredClaims

			parsed, err := jwt.ParseWithClaims(sent[0], &claims, func(*jwt.Token) (any, error) { return &key.PublicKey, nil },
				jwt.WithValidMethods([]string{"RS256"}), jwt.WithTimeFunc(env.clock.Now))
			require.NoError(t, err)
			assert.True(t, parsed.Valid)
			assert.Equal(t, strconv.FormatInt(appID, 10), claims.Issuer)
			assert.Equal(t, env.clock.Now().Add(-time.Minute).Unix(), claims.IssuedAt.Unix(), "iat is backdated by a minute")
			assert.Equal(t, env.clock.Now().Add(9*time.Minute).Unix(), claims.ExpiresAt.Unix(), "exp is within 10 minutes")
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
	assert.Equal(t, "Bearer "+env.token(2), reqs[len(reqs)-1].Authorization)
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
		name       string
		status     int
		wantReason string
		retryable  bool
	}{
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

			_, err := env.get(t.Context())

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			require.ErrorIs(t, err, httpstore.ErrGitHubAppExchange)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.Equal(t, tt.retryable, fetch.Retryable)
			assert.Contains(t, err.Error(), strconv.Itoa(tt.status))
			assert.Empty(t, env.fake.Requests(), "no contents request without a token")
		})
	}
}

func TestGitHubApp_ExchangeAnswerNotAToken(t *testing.T) {
	t.Parallel()

	bodies := map[string]string{
		"not json":          "<html>" + appBodyMarker + "</html>",
		"no token":          `{"expires_at":"2099-01-01T00:00:00Z"}`,
		"no expiry":         `{"token":"x"}`,
		"expired already":   `{"token":"x","expires_at":"2001-01-01T00:00:00Z"}`,
		"a header injected": `{"token":"a\r\nX-Evil: 1","expires_at":"2099-01-01T00:00:00Z"}`,
		"padded":            `{"token":" x","expires_at":"2099-01-01T00:00:00Z"}`,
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
		{name: "no app id", wantErr: httpstore.ErrGitHubAuth, cfg: httpstore.GitHubConfig{InstallationID: 2, AppPrivateKey: secret}},
		{name: "no installation", wantErr: httpstore.ErrGitHubAuth, cfg: httpstore.GitHubConfig{AppID: 1, AppPrivateKey: secret}},
		{name: "no key", wantErr: httpstore.ErrGitHubAuth, cfg: httpstore.GitHubConfig{AppID: 1, InstallationID: 2}},
		{name: "only a key", wantErr: httpstore.ErrGitHubAuth, cfg: httpstore.GitHubConfig{AppPrivateKey: secret}},
		{
			name: "a key that is no PEM", wantErr: httpstore.ErrGitHubAppKey,
			cfg: httpstore.GitHubConfig{AppID: 1, InstallationID: 2, AppPrivateKey: storekit.NewSecret("PLANTED-NOT-A-KEY")},
		},
		{
			name: "a PEM that is no key", wantErr: httpstore.ErrGitHubAppKey,
			cfg: httpstore.GitHubConfig{
				AppID: 1, InstallationID: 2,
				AppPrivateKey: storekit.NewSecret(string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("x")}))),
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
		name  string
		step  func(env *appEnv)
	}{
		{name: "a good exchange", setup: func(*appEnv) {}},
		{name: "401 at the exchange", setup: func(e *appEnv) { e.fail.Store(401) }},
		{name: "404 installation", setup: func(e *appEnv) { e.fail.Store(404) }},
		{
			name: "malformed answer",
			setup: func(e *appEnv) {
				e.fake.Installation(appInstall, func(string) (int, string) { return 201, appTokenMarker + "{" + appBodyMarker })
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

			var errs []error

			_, err := env.get(ctx)
			errs = append(errs, err)

			if tt.step != nil {
				// the first read took a token; the step breaks the refresh
				tt.step(env)

				_, err = env.get(ctx)
				errs = append(errs, err)
			}

			pass.End()

			var logged bytes.Buffer

			logger := slog.New(slog.NewJSONHandler(&logged, nil))
			outputs := map[string]string{
				"store": fmt.Sprintf("%v %+v %#v %s", env.store, env.store, env.store, env.store),
				"cfg":   fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg),
			}

			for i, e := range errs {
				if e != nil {
					logger.LogAttrs(ctx, slog.LevelWarn, "the pass failed", slog.Any("err", e))

					outputs["error"+strconv.Itoa(i)] = e.Error() + fmt.Sprintf("%+v", e)
				}
			}

			logger.LogAttrs(ctx, slog.LevelInfo, "cfg", slog.Any("cfg", cfg), slog.Any("store", env.store))

			outputs["log"] = logged.String()

			for _, span := range sink.Ended() {
				for _, kv := range span.Attributes() {
					outputs["span "+span.Name()+" "+string(kv.Key)] = kv.Value.Emit()
				}

				for _, ev := range span.Events() {
					outputs["event "+ev.Name] = ev.Name

					for _, kv := range ev.Attributes {
						outputs["event "+string(kv.Key)] = kv.Value.Emit()
					}
				}

				outputs["status "+span.Name()] = span.Status().Description
			}

			markers := map[string]string{"token": appTokenMarker, "body": appBodyMarker}

			for _, j := range env.fake.Exchanges() {
				markers["jwt "+j[:12]] = j
			}

			for i, line := range bytes.Split([]byte(env.pem), []byte("\n")) {
				if len(line) > 20 && !bytes.HasPrefix(line, []byte("-----")) {
					markers["key line "+strconv.Itoa(i)] = string(line)
				}
			}

			for name, out := range outputs {
				for marker, value := range markers {
					assert.NotContains(t, out, value, name+" holds the "+marker)
				}
			}

			assertExchangeSpanUnderPass(t, sink)
		})
	}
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

		if span.SpanKind() == trace.SpanKindClient && span.Name() == "HTTP POST" {
			posts++
		}
	}

	assert.NotZero(t, posts, "the exchange has a client span, got %v", names)
}
