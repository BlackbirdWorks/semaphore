package httpstore

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// appJWTBackdate is how far the iat of the App JWT lies in the past, for a clock that runs ahead of GitHub (the
	// value of the GitHub documentation and of GO Feature Flag).
	appJWTBackdate = 60 * time.Second
	// appJWTLife is the lifetime of the App JWT: GitHub allows at most 10 minutes.
	appJWTLife = 9 * time.Minute
	// appRefreshMargin is how long before the expiry of an installation token the next one is asked for.
	appRefreshMargin = 5 * time.Minute
	// appRetryDelay is how long after a failed exchange no new exchange is tried: the failure is answered at once.
	appRetryDelay = 10 * time.Second
	// appMarginDivisor keeps the margin below half of the lifetime of a token that lives only a short time.
	appMarginDivisor = 2
	// appMaxBody bounds the body of an answer of the exchange.
	appMaxBody = 64 << 10
)

var (
	// ErrGitHubAuth is the cause of a setting with both the token and the App settings, or only a part of the App
	// settings.
	ErrGitHubAuth = errors.New(
		"objectstore: set either the token or all of the App settings (app id, installation id, private key)")
	// ErrGitHubAppKey is the cause of an App private key that is not a PEM encoded RSA key (PKCS#1 or PKCS#8).
	ErrGitHubAppKey = errors.New("objectstore: the github app private key is not a PEM encoded RSA key")
	// ErrGitHubAppExchange is the cause of a failed exchange of the App JWT for an installation token. The text holds
	// the status of the answer, never its body.
	ErrGitHubAppExchange = errors.New("objectstore: the github app installation token could not be obtained")
)

// installationTokens signs the JWT of a GitHub App, exchanges it for an installation token and renews the token in
// memory shortly before it expires. Nothing is written to disk. It is safe for concurrent use: the exchange is made
// under the lock, so concurrent callers that find no usable token wait for one exchange.
type installationTokens struct {
	key      *rsa.PrivateKey
	now      func() time.Time
	lastErr  error
	expires  time.Time
	refresh  time.Time
	retryAt  time.Time
	token    string
	endpoint string
	appID    int64
	install  int64
	mu       sync.Mutex
}

// parseAppKey reads a PEM encoded RSA private key, PKCS#1 ("RSA PRIVATE KEY", as GitHub issues it) or PKCS#8.
func parseAppKey(pemText string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, ErrGitHubAppKey
	}

	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err == nil {
		return key, nil
	}

	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, ErrGitHubAppKey
	}

	rsaKey, ok := parsed.(*rsa.PrivateKey)
	if ok {
		return rsaKey, nil
	}

	return nil, ErrGitHubAppKey
}

// authorize is [Config.Authorize]: the Authorization header value with the current installation token.
func (t *installationTokens) authorize(ctx context.Context, client *http.Client) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.now()
	if t.token != "" && now.Before(t.refresh) {
		return "Bearer " + t.token, nil
	}

	usable := t.token != "" && now.Before(t.expires)

	if now.Before(t.retryAt) {
		if usable {
			return "Bearer " + t.token, nil
		}

		return "", t.lastErr
	}

	err := t.exchange(ctx, client, now)
	if err == nil {
		return "Bearer " + t.token, nil
	}

	if ctx.Err() != nil {
		return "", fmt.Errorf("%w", storekit.Interrupted(ctx.Err()))
	}

	t.retryAt, t.lastErr = now.Add(appRetryDelay), err

	// a failed renewal keeps the token that is still valid; an expired one cannot be sent
	if usable {
		return "Bearer " + t.token, nil
	}

	return "", err
}

// exchange signs a JWT and asks for an installation token. On success it sets the token and the times; on failure
// the held token stays as it was.
func (t *installationTokens) exchange(ctx context.Context, client *http.Client, now time.Time) error {
	signed, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.RegisteredClaims{
		Issuer:    strconv.FormatInt(t.appID, 10),
		IssuedAt:  jwt.NewNumericDate(now.Add(-appJWTBackdate)),
		ExpiresAt: jwt.NewNumericDate(now.Add(appJWTLife)),
	}).SignedString(t.key)
	if err != nil {
		return &objectstore.FetchError{Err: ErrGitHubAppKey, Reason: objectstore.ReasonDenied}
	}

	addr := t.endpoint + "/app/installations/" + strconv.FormatInt(t.install, 10) + "/access_tokens"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr, http.NoBody)
	if err != nil {
		return &objectstore.FetchError{Err: ErrGitHubAppExchange, Reason: objectstore.ReasonDenied}
	}

	req.Header.Set("Authorization", "Bearer "+signed)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-Github-Api-Version", ghAPIVersion)
	req.Header.Set("User-Agent", storekit.UserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%w", storekit.TransportFailure(err))
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return exchangeStatus(resp.StatusCode, t.token != "")
	}

	return t.accept(resp.Body, now)
}

// exchangeStatus maps a refused exchange. A refusal of a first exchange is a denial (wrong key, app or
// installation); once a token was held, any failure is a retryable one, as the flag sets keep what they served.
func exchangeStatus(status int, hadToken bool) error {
	err := fmt.Errorf("%w: status %d", ErrGitHubAppExchange, status)

	switch {
	case !hadToken && (status == http.StatusUnauthorized || status == http.StatusForbidden ||
		status == http.StatusNotFound || status == http.StatusUnprocessableEntity):
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	case status == http.StatusTooManyRequests:
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true, Throttled: true}
	default:
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
	}
}

// notAToken is the error of an answer that holds no usable installation token. It never holds the body.
func notAToken() error {
	return &objectstore.FetchError{
		Err:    fmt.Errorf("%w: the answer is not an installation token", ErrGitHubAppExchange),
		Reason: objectstore.ReasonError, Retryable: true,
	}
}

// accept reads the answer of the exchange and holds the token. The error text never holds the body.
func (t *installationTokens) accept(body io.Reader, now time.Time) error {
	var answer map[string]any

	raw, err := boundedio.Read(body, appMaxBody)
	if err != nil || jsonkit.Unmarshal(raw, &answer) != nil {
		return notAToken()
	}

	// the keys are the ones of the GitHub answer
	token, _ := answer["token"].(string)
	expiresText, _ := answer["expires_at"].(string)

	expires, err := time.Parse(time.RFC3339, expiresText)
	if err != nil || token == "" || !expires.After(now) || storekit.CheckHTTPHeaderValue(token) != nil ||
		strings.TrimSpace(token) != token {
		return notAToken()
	}

	life := expires.Sub(now)
	t.token, t.expires = token, expires
	t.refresh = expires.Add(-min(appRefreshMargin, life/appMarginDivisor))
	t.retryAt, t.lastErr = time.Time{}, nil

	return nil
}

// newInstallationTokens checks the App settings and returns the source of installation tokens for the API address.
func newInstallationTokens(
	appID, install int64, privateKey storekit.Secret, endpoint string, now func() time.Time,
) (*installationTokens, error) {
	if appID <= 0 || install <= 0 || !privateKey.IsSet() {
		return nil, ErrGitHubAuth
	}

	key, err := parseAppKey(privateKey.Reveal())
	if err != nil {
		return nil, err
	}

	if now == nil {
		now = clock.Now
	}

	return &installationTokens{key: key, now: now, endpoint: endpoint, appID: appID, install: install}, nil
}
