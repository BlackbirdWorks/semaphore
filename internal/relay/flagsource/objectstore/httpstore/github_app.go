package httpstore

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/jsontext"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

const (
	// appJWTBackdate is how far the iat of the App JWT lies in the past, for a clock that runs ahead of GitHub (the
	// value of the GitHub documentation and of GO Feature Flag).
	appJWTBackdate = 60 * time.Second
	// appJWTLife is the lifetime of the App JWT: GitHub allows at most 10 minutes.
	appJWTLife = 9 * time.Minute
	// appRefreshMargin is how long before the expiry of an installation token the next one is asked for.
	appRefreshMargin = 5 * time.Minute
	// appRetryDelay is how long after an exchange, failed or not, no new exchange is tried: a failure is answered at
	// once, and a token that lives only a short time is not renewed at every read.
	appRetryDelay = 10 * time.Second
	// appMarginDivisor keeps the margin below half of the lifetime of a token that lives only a short time.
	appMarginDivisor = 2
	// appMaxLife caps the life of a token: GitHub documents one hour; an answer with a later expiry is renewed at
	// this age, so that a far-future value does not keep a revoked token for ever.
	appMaxLife = 70 * time.Minute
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
	// ErrGitHubAppExchangePaused is the cause of a read that has no token while the pause between two exchanges
	// lasts. It also matches [ErrGitHubAppExchange]. A store that holds the last refusal of the server answers with
	// that refusal instead.
	ErrGitHubAppExchangePaused = errors.New("objectstore: the next exchange of the github app token is not due yet")
)

var errNotAnObject = errors.New("the answer is not one JSON object")

// GitHubAppTokens signs the JWT of a GitHub App, exchanges it for an installation token and renews the token in
// memory shortly before it expires. Nothing is written to disk. It is safe for concurrent use.
//
// One exchange runs at a time (see [GitHubAppTokens.Authorize]); no two exchanges start less than [appRetryDelay]
// apart, whether the first one succeeded or not.
type GitHubAppTokens struct {
	// expires and refresh are the end of the token and the time its renewal starts: dates, compared with the date
	// the server gives. next is the earliest time of the next exchange: elapsed time (see [GitHubAppTokens.elapsed]).
	expires time.Time
	refresh time.Time
	next    time.Time
	asked   time.Time // the end of the wait that a throttled exchange asked for, elapsed time
	lastErr error
	key     *rsa.PrivateKey
	now     func() time.Time // nil: the clock of the module
	flight  *tokenFlight
	address *url.URL
	token   storekit.Secret
	appID   int64
	mu      sync.Mutex
}

// GitHubAppConfig is what [NewGitHubAppTokens] needs: the App settings and the API address.
type GitHubAppConfig struct {
	// Endpoint is the endpoint of the contents API: https://api.github.com or https://host/api/v3.
	Endpoint string
	// PrivateKey is the PEM encoded RSA private key of the App.
	PrivateKey storekit.Secret
	// AppID is the id of the App.
	AppID int64
	// InstallationID is the id of the installation of the App.
	InstallationID int64
}

// GitHubAppOption changes an optional setting of [NewGitHubAppTokens].
type GitHubAppOption func(*GitHubAppTokens)

// tokenFlight is the exchange that is in progress. done is closed when it ended; started is the elapsed time at which
// it began.
type tokenFlight struct {
	started time.Time
	done    chan struct{}
}

// grant is the answer of a successful exchange.
type grant struct {
	expires time.Time
	token   storekit.Secret
}

// installationToken holds the two members of the GitHub answer that the exchange uses.
type installationToken struct {
	token     string
	expiresAt string
}

// WithClock sets the clock of the tokens, read for the dates and for the pacing of the exchanges. A nil clock keeps
// the clock of the module: dates from [clock.Now] and the pacing of the exchanges from [clock.Mono].
func WithClock(now func() time.Time) GitHubAppOption {
	return func(t *GitHubAppTokens) { t.now = now }
}

// NewGitHubAppTokens checks the App settings and returns the source of installation tokens for the API address of
// the configuration. Its [GitHubAppTokens.Authorize] is a [Config.Authorize].
func NewGitHubAppTokens(cfg GitHubAppConfig, opts ...GitHubAppOption) (*GitHubAppTokens, error) {
	if cfg.AppID <= 0 || cfg.InstallationID <= 0 || cfg.PrivateKey.IsZero() {
		return nil, ErrGitHubAuth
	}

	key, err := parseAppKey(cfg.PrivateKey.Reveal())
	if err != nil {
		return nil, err
	}

	address, err := url.Parse(
		cfg.Endpoint + "/app/installations/" + strconv.FormatInt(cfg.InstallationID, 10) + "/access_tokens",
	)
	if err != nil {
		return nil, fmt.Errorf("%w: the endpoint is not an address", ErrGitHubAuth)
	}

	tokens := &GitHubAppTokens{key: key, address: address, appID: cfg.AppID}
	for _, opt := range opts {
		opt(tokens)
	}

	return tokens, nil
}

// Format implements [fmt.Formatter]: no verb prints the token or the key.
func (*GitHubAppTokens) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte("githubAppTokens{[redacted]}"))
}

// LogValue implements [slog.LogValuer].
func (*GitHubAppTokens) LogValue() slog.Value {
	return slog.StringValue("githubAppTokens{[redacted]}")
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

// Authorize is [Config.Authorize]: the Authorization header value with the current installation token.
//
// The exchange of a token runs once for all callers: the first caller that needs it starts it, the others wait for
// it. It runs in its own goroutine on a context without the cancellation of the first caller (its values, such as the
// logger and the span, stay), so a caller that leaves does not fail the others. Every caller, the first included,
// waits on the exchange and on its own context, and returns at once when its context ends. The goroutine ends at the
// latest when the timeout of the client of the store ends the request: nothing outlives the store without a bound.
func (t *GitHubAppTokens) Authorize(ctx context.Context, client *http.Client) (string, error) {
	for {
		t.mu.Lock()
		now := t.date()

		if !t.token.IsZero() && now.Before(t.refresh) {
			auth := "Bearer " + t.token.Reveal()

			t.mu.Unlock()

			return auth, nil
		}

		flight := t.flight

		if flight == nil {
			started := t.elapsed()

			if started.Before(t.next) {
				auth, err := t.withoutExchange(now)

				t.mu.Unlock()

				return auth, err
			}

			flight = &tokenFlight{done: make(chan struct{}), started: started}
			t.flight = flight

			go t.run(context.WithoutCancel(ctx), client, flight, now, !t.token.IsZero())
		}

		t.mu.Unlock()

		select {
		case <-flight.done:
		case <-ctx.Done():
			return "", fmt.Errorf("wait for installation token: %w", storekit.Interrupted(ctx.Err()))
		}
	}
}

// Reject is [Config.Reject]: the server refused the Authorization value with a 401, so the installation token it
// holds was revoked or ended early. The token is dropped, and the next [GitHubAppTokens.Authorize] asks for a new one,
// no sooner than [appRetryDelay] after the last exchange, so a refusal cannot make the store call GitHub in a loop.
// A value that is not the current token (another caller already renewed it) changes nothing.
func (t *GitHubAppTokens) Reject(authorization string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.token.IsZero() || authorization != "Bearer "+t.token.Reveal() {
		return
	}

	t.token, t.expires, t.refresh = storekit.Secret{}, time.Time{}, time.Time{}
}

// AskedWait is [Config.AuthorizeWait]: what is left of the wait that a throttled exchange (429, 503 or a rate limit
// answer) asked for, zero when none is. It runs also while [GitHubAppTokens.Authorize] still gives a valid token.
func (t *GitHubAppTokens) AskedWait() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.asked.IsZero() {
		return 0
	}

	return max(t.asked.Sub(t.elapsed()), 0)
}

// date is the current date.
func (t *GitHubAppTokens) date() time.Time {
	if t.now != nil {
		return t.now()
	}

	return clock.Now()
}

// elapsed is the time of the pacing of the exchanges: elapsed time, which a step of the system clock does not change.
func (t *GitHubAppTokens) elapsed() time.Time {
	if t.now != nil {
		return t.now()
	}

	return clock.Mono()
}

// withoutExchange answers while no new exchange may start: the token that is still valid, else the error of the last
// exchange, else the error of a token that ended. The caller holds the lock.
func (t *GitHubAppTokens) withoutExchange(now time.Time) (string, error) {
	switch {
	case !t.token.IsZero() && now.Before(t.expires):
		return "Bearer " + t.token.Reveal(), nil
	case t.lastErr != nil:
		return "", t.pausedError()
	default:
		return "", &objectstore.FetchError{
			Err: fmt.Errorf(
				"%w: the token ended and the next exchange is not due yet: %w", ErrGitHubAppExchange,
				ErrGitHubAppExchangePaused),
			Reason: objectstore.ReasonError, Retryable: true,
		}
	}
}

// pausedError is the error of the last exchange, with what is left of a wait that it asked for. The caller holds the
// lock.
func (t *GitHubAppTokens) pausedError() error {
	fetch, ok := errors.AsType[*objectstore.FetchError](t.lastErr)
	if !ok || fetch.RetryAfter <= 0 {
		return t.lastErr
	}

	left := *fetch
	left.RetryAfter = max(t.next.Sub(t.elapsed()), 0)

	return &left
}

// run is the exchange of a flight. It holds the result, then lets the waiters go.
func (t *GitHubAppTokens) run(
	ctx context.Context, client *http.Client, flight *tokenFlight, now time.Time, hadToken bool,
) {
	var got grant

	var err error

	// a panic of the exchange is its error: the flight still ends and its waiters are released
	panicErr := panicguard.Call(ctx, "github app token exchange", func() {
		got, err = t.exchange(ctx, client, now, hadToken)
	})
	if panicErr != nil {
		err = &objectstore.FetchError{
			Err: fmt.Errorf("%w: %w", ErrGitHubAppExchange, panicErr), Reason: objectstore.ReasonError, Retryable: true,
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	// the interval starts when the exchange ends, drain of its body included: a slow body must not use it up, or the
	// waiters of this flight would start another exchange instead of receiving its answer
	t.next = t.elapsed().Add(appRetryDelay)

	if err != nil {
		t.lastErr = err

		// no exchange before the time that GitHub asked for
		fetch, ok := errors.AsType[*objectstore.FetchError](err)
		if ok && fetch.RetryAfter > appRetryDelay {
			t.next = t.elapsed().Add(fetch.RetryAfter)
		}

		if ok && fetch.Throttled && fetch.RetryAfter > 0 {
			t.asked = t.elapsed().Add(fetch.RetryAfter)
		}
	} else {
		life := min(got.expires.Sub(now), appMaxLife)
		t.token, t.expires = got.token, now.Add(life)
		t.refresh = t.expires.Add(-min(appRefreshMargin, life/appMarginDivisor))
		t.lastErr = nil
	}

	t.flight = nil

	close(flight.done)
}

// exchange signs a JWT and asks for an installation token. It holds no lock and changes no state.
func (t *GitHubAppTokens) exchange(
	ctx context.Context, client *http.Client, now time.Time, hadToken bool,
) (grant, error) {
	// iss is a number, as GO Feature Flag sends it
	signed, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": t.appID,
		"iat": now.Add(-appJWTBackdate).Unix(),
		"exp": now.Add(appJWTLife).Unix(),
	}).SignedString(t.key)
	if err != nil {
		return grant{}, &objectstore.FetchError{Err: ErrGitHubAppKey, Reason: objectstore.ReasonDenied}
	}

	req := (&http.Request{
		Method: http.MethodPost, URL: t.address, Header: http.Header{}, Body: http.NoBody,
	}).WithContext(ctx)

	req.Header.Set("Authorization", "Bearer "+signed)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-Github-Api-Version", ghAPIVersion)
	req.Header.Set("User-Agent", storekit.UserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return grant{}, fmt.Errorf("exchange installation token: %w", storekit.TransportFailure(err))
	}

	defer func() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return grant{}, exchangeStatus(resp, hadToken, now)
	}

	return accept(resp.Body, now)
}

// exchangeStatus maps a refused exchange. A rate limit answer (429, or 403 that says no request remains or asks for a
// wait, as the store reads the answers of GitHub) is throttling and retryable, with the wait of [rateLimitWait]. A
// refusal of a first exchange is a denial (wrong key, app or installation); once a token was held, any failure is a
// retryable one, as the flag sets keep what they served.
func exchangeStatus(resp *http.Response, hadToken bool, now time.Time) error {
	status := resp.StatusCode
	err := fmt.Errorf("%w: status %d", ErrGitHubAppExchange, status)
	retryAfter := resp.Header.Get("Retry-After")

	switch {
	case status == http.StatusTooManyRequests ||
		status == http.StatusForbidden && (retryAfter != "" || limitHeadersSayNone(resp, "X-RateLimit-Remaining", nil)):
		return &objectstore.FetchError{
			Err: err, Reason: objectstore.ReasonError, Retryable: true, Throttled: true,
			RetryAfter: rateLimitWait(resp, now),
		}
	case !hadToken && (status == http.StatusUnauthorized || status == http.StatusForbidden ||
		status == http.StatusNotFound || status == http.StatusUnprocessableEntity):
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	default:
		return &objectstore.FetchError{
			Err: err, Reason: objectstore.ReasonError, Retryable: true,
			Throttled:  status == http.StatusServiceUnavailable,
			RetryAfter: storekit.RetryAfterAt(retryAfter, now),
		}
	}
}

// rateLimitWait is the wait of a rate limit answer of the exchange: the later of its Retry-After and, when no request
// remains (or a 429 does not say how many do), its reset time.
func rateLimitWait(resp *http.Response, now time.Time) time.Duration {
	wait := storekit.RetryAfterAt(resp.Header.Get("Retry-After"), now)
	remaining := strings.TrimSpace(resp.Header.Get("X-Ratelimit-Remaining"))

	if remaining == "0" || remaining == "" && resp.StatusCode == http.StatusTooManyRequests {
		wait = max(wait, resetIn(resp, "X-Ratelimit-Reset", now))
	}

	return wait
}

// notAToken is the error of an answer that holds no usable installation token. It never holds the body.
func notAToken() error {
	return &objectstore.FetchError{
		Err:    fmt.Errorf("%w: the answer is not an installation token", ErrGitHubAppExchange),
		Reason: objectstore.ReasonError, Retryable: true,
	}
}

// accept reads the answer of the exchange. The error text never holds the body. An answer without an expiry is
// refused: GitHub always sends one.
func accept(body io.Reader, now time.Time) (grant, error) {
	raw, err := boundedio.Read(body, appMaxBody)
	if err != nil {
		return grant{}, notAToken()
	}

	answer, err := readInstallationToken(raw)
	if err != nil {
		return grant{}, notAToken()
	}

	token := answer.token

	expires, err := time.Parse(time.RFC3339, answer.expiresAt)
	if err != nil || token == "" || !expires.After(now) || storekit.CheckHTTPHeaderValue(token) != nil ||
		strings.TrimSpace(token) != token {
		return grant{}, notAToken()
	}

	return grant{token: storekit.NewSecret(token), expires: expires}, nil
}

// readInstallationToken reads the members "token" and "expires_at" of the GitHub answer and skips the others. It
// reads tokens, not a tagged struct: the wire name expires_at is not a name the tag rules of this repository accept.
// A member that is not a string reads as empty, and a repeated member keeps its last value whatever its type, so
// a repeated member whose last value is not a string leaves it empty.
func readInstallationToken(raw []byte) (installationToken, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(raw), jsonkit.Lenient())

	var answer installationToken

	open, err := dec.ReadToken()
	if err != nil || open.Kind() != '{' {
		return installationToken{}, errNotAnObject
	}

	for dec.PeekKind() != '}' {
		name, nameErr := dec.ReadToken()
		if nameErr != nil {
			return installationToken{}, fmt.Errorf("reading a member name: %w", nameErr)
		}

		target := answer.target(name.String())
		if target == nil {
			err = dec.SkipValue()
			if err != nil {
				return installationToken{}, fmt.Errorf("skipping a member: %w", err)
			}

			continue
		}

		if dec.PeekKind() != '"' {
			err = dec.SkipValue()
			if err != nil {
				return installationToken{}, fmt.Errorf("skipping a member: %w", err)
			}

			*target = ""

			continue
		}

		value, valueErr := dec.ReadToken()
		if valueErr != nil {
			return installationToken{}, fmt.Errorf("reading a member: %w", valueErr)
		}

		*target = value.String()
	}

	_, err = dec.ReadToken() // the closing brace
	if err != nil {
		return installationToken{}, fmt.Errorf("reading the end of the object: %w", err)
	}

	_, err = dec.ReadToken()
	if !errors.Is(err, io.EOF) {
		return installationToken{}, errNotAnObject
	}

	return answer, nil
}

// target is the field that holds the member of that name, nil for a member the exchange does not use.
func (a *installationToken) target(name string) *string {
	switch name {
	case "token":
		return &a.token
	case "expires_at":
		return &a.expiresAt
	default:
		return nil
	}
}
