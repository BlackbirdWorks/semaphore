package githubretriever

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

const (
	// maxErrorBodyBytes is how much of an error response is read to build the error message.
	maxErrorBodyBytes = 512
	// maxTokenBodyBytes is the largest answer to the request of an installation access token.
	maxTokenBodyBytes = 64 << 10
)

var errRequestTo = errors.New("request to")

var (
	errGithubAppGithubTokenAnd = errors.New(
		"github app: GithubToken and GitHub App fields are mutually exclusive",
	)
	errGithubAppAppIDInstallationID = errors.New(
		"github app: AppID, InstallationID and PrivateKey or PrivateKeyFile are all required",
	)
	errMintAborted                         = errors.New("github app: the installation token request was aborted")
	errMissingMandatoryInformationFilePath = errors.New("missing mandatory information filePath")
	errGithubAppAccessTokens               = errors.New("github app: access_tokens endpoint returned")
	errGithubAppTokenResponse              = errors.New("github app: token response contained no token")
	errGithubAppTokenResponseContained     = errors.New("github app: token response contained no expires_at")
	errGithubAppFailedTo                   = errors.New("github app: failed to decode PEM block from private key")
	errGithubAppNotRSA                     = errors.New("github app: the private key is not an RSA key")
	errRateLimitExceededNext               = errors.New("rate limit exceeded. Next call will be after")
	errFilepathMustNotContain              = errors.New("filepath must not contain '..'")
	errRepositorySlugMustNot               = errors.New("repository slug must not contain '..'")
)

// compile-time check of the interface implemented by the type.
var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Retriever is a configuration struct for a GitHub retriever.
type Retriever struct {
	rateLimitReset time.Time
	tokenExpiresAt time.Time
	// httpClient is the http.Client if you want to override it.
	httpClient httpclient.HTTPClient
	// minting is the call that mints the installation token now; the calls that need the token wait for it. It is
	// set and cleared with mu held, and the call runs without mu.
	minting *tokenMint
	// parsedKey is the parsed App key. It is valid for the key file it was read from, as stamped by keyStamp: a file
	// that changed is read again. Shutdown and a refused token mint drop it.
	parsedKey *rsa.PrivateKey
	// keyStamp is the size and modification time of PrivateKeyFile when parsedKey was read.
	keyStamp fileStamp
	// FS is where PrivateKeyFile is read from; nil is the operating system.
	FS             fs.FS
	Branch         string // default is main
	FilePath       string
	GithubToken    string
	RepositorySlug string
	// BaseURL is the base URL for the GitHub API.
	// If not specified, it defaults to "https://api.github.com" for GitHub.com.
	// For GitHub Enterprise instances, specify your instance URL (e.g., "https://github.acme.com/api/v3").
	BaseURL string
	// cached installation token state (GitHub App auth only)
	cachedToken    string
	PrivateKey     string // PEM-encoded RSA private key
	PrivateKeyFile string // path to a PEM file; takes precedence over PrivateKey if both are set
	status         retriever.Status
	Timeout        time.Duration // default is 10 seconds
	// rate limit fields
	rateLimitRemaining int
	InstallationID     int64
	// GitHub App authentication fields.
	// AppID and InstallationID are required together with either
	// PrivateKey (PEM string) or PrivateKeyFile (path to a PEM file).
	// Mutually exclusive with GithubToken / AuthToken.
	AppID int64
	// mu guards the rate limit fields, the cached installation token, the status and the parsed key: a Retrieve holds
	// it only while it reads or writes them, never across a request or a file read.
	mu sync.Mutex
}

// fileStamp identifies a version of a file: a file with another size or modification time is another version.
type fileStamp struct {
	modTime time.Time
	size    int64
}

// tokenMint is one call to the installation token endpoint, shared by the calls that wait for it.
type tokenMint struct {
	done      chan struct{}
	err       error
	expiresAt time.Time
	token     string
}

// installationTokenResponse is the JSON body returned by the access_tokens endpoint.
type installationTokenResponse struct {
	ExpiresAt time.Time `json:"expires_at"` //nolint:tagliatelle // GitHub REST API (installation access token)
	Token     string    `json:"token"`
}

// tokenGrant is the answer of one exchange: the token and its expiry, and the HTTP status of the answer (0 when there
// was none).
type tokenGrant struct {
	expiresAt time.Time
	token     string
	status    int
}

// Init validates the authentication configuration.
func (r *Retriever) Init(_ context.Context, _ *string) error {
	r.setStatus(retriever.RetrieverNotReady)

	err := r.validateAppAuth()
	if err != nil {
		r.setStatus(retriever.RetrieverError)

		return err
	}

	r.setStatus(retriever.RetrieverReady)

	return nil
}

// Shutdown drops the cached installation token and sets the status as not ready.
func (r *Retriever) Shutdown(_ context.Context) error {
	r.mu.Lock()
	r.parsedKey = nil
	r.mu.Unlock()

	r.invalidateCachedToken()
	r.setStatus(retriever.RetrieverNotReady)

	return nil
}

// Status is the function returning the internal state of the retriever.
func (r *Retriever) Status() retriever.Status {
	if r == nil {
		return retriever.RetrieverNotReady
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.status == "" {
		return retriever.RetrieverNotReady
	}

	return r.status
}

// Retrieve is the function in charge of fetching the flag configuration.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	if r.FilePath == "" || r.RepositorySlug == "" {
		return nil, fmt.Errorf("%w=%s, repositorySlug=%s", errMissingMandatoryInformationFilePath,
			r.FilePath,
			r.RepositorySlug,
		)
	}

	// default branch is main
	branch := r.Branch
	if branch == "" {
		branch = "main"
	}

	token, err := r.resolveToken(ctx)
	if err != nil {
		return nil, err
	}

	checkRateLimitErr := r.checkRateLimit()
	if checkRateLimitErr != nil {
		return nil, checkRateLimitErr
	}

	requestURL, err := r.buildURL(branch)
	if err != nil {
		return nil, err
	}

	resp, err := r.fetchWithRetry(ctx, requestURL, token)
	if err != nil {
		return nil, err
	}

	defer func() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()
	}()

	checkResponseErrorErr := r.checkResponseError(resp, requestURL)
	if checkResponseErrorErr != nil {
		return nil, checkResponseErrorErr
	}

	body, err := boundedio.Read(resp.Body, shared.MaxBodyBytes)
	if err != nil {
		return nil, fmt.Errorf("read GitHub response body: %w", err)
	}

	return body, nil
}

// SetHTTPClient is here if you want to override the default [http.Client] we are using.
// It is also used for the tests.
func (r *Retriever) SetHTTPClient(client httpclient.HTTPClient) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.httpClient = client
}

func (r *Retriever) setStatus(status retriever.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.status = status
}

// fetchWithRetry fetches the URL. On a 401 with App auth, the cached token may have just expired: it is
// invalidated and the request is retried once with a fresh token. It is not a backoff (the second try is immediate,
// after a token refresh), so poller.Backoff, a schedule of waits, does not apply.
func (r *Retriever) fetchWithRetry(ctx context.Context, requestURL, token string) (*http.Response, error) {
	resp, err := r.fetch(ctx, requestURL, token)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusUnauthorized && r.isAppAuth() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()

		r.invalidateCachedToken()

		token, err = r.resolveToken(ctx)
		if err != nil {
			return nil, err
		}

		return r.fetch(ctx, requestURL, token)
	}

	return resp, nil
}

// validateAppAuth checks that GitHub App fields are either all unset, or complete,
// usable and not mixed with GithubToken.
func (r *Retriever) validateAppAuth() error {
	if r.AppID == 0 && r.InstallationID == 0 && r.PrivateKey == "" && r.PrivateKeyFile == "" {
		return nil
	}

	if r.GithubToken != "" {
		return errGithubAppGithubTokenAnd
	}

	if !r.isAppAuth() {
		return errGithubAppAppIDInstallationID
	}

	_, err := r.loadPrivateKey()

	return err
}

// fetch calls the contents API with the given token and records the rate limit headers.
func (r *Retriever) fetch(ctx context.Context, contentsURL, token string) (*http.Response, error) {
	r.mu.Lock()
	client := r.httpClient
	r.mu.Unlock()

	resp, err := shared.CallHTTPAPI(
		ctx,
		contentsURL,
		http.MethodGet,
		"",
		r.Timeout,
		r.buildHeaders(token),
		client,
	)
	if err != nil {
		return nil, fmt.Errorf("fetch GitHub contents: %w", err)
	}

	r.updateRateLimit(resp.Header)

	return resp, nil
}

// isAppAuth reports whether GitHub App auth fields are configured.
func (r *Retriever) isAppAuth() bool {
	return r.AppID != 0 && r.InstallationID != 0 && (r.PrivateKey != "" || r.PrivateKeyFile != "")
}

// resolveToken returns the bearer token to use for the current request.
// For PAT auth it returns GithubToken directly.
// For App auth it returns a cached installation token, refreshing it when needed.
func (r *Retriever) resolveToken(ctx context.Context) (string, error) {
	if !r.isAppAuth() {
		return r.GithubToken, nil
	}

	for {
		r.mu.Lock()

		// Refresh ~5 minutes before expiry so we never send an about-to-expire token.
		if r.cachedToken != "" && clock.Now().Before(r.tokenExpiresAt.Add(-5*time.Minute)) {
			token := r.cachedToken
			r.mu.Unlock()

			return token, nil
		}

		if running := r.minting; running != nil {
			// one call mints, the others wait for it: the lock is not held while the endpoint answers
			r.mu.Unlock()

			token, retry, err := awaitMint(ctx, running)
			if retry {
				continue
			}

			return token, err
		}

		mint := &tokenMint{done: make(chan struct{})}
		r.minting = mint
		r.mu.Unlock()

		return r.mint(ctx, mint)
	}
}

// awaitMint waits for the call that mints the token. It tells to try again when that call was cancelled and this one
// was not.
func awaitMint(ctx context.Context, running *tokenMint) (string, bool, error) {
	select {
	case <-running.done:
	case <-ctx.Done():
		return "", false, fmt.Errorf("github app: waiting for the installation token: %w", ctx.Err())
	}

	if running.err == nil {
		return running.token, false, nil
	}

	cancelled := errors.Is(running.err, context.Canceled) || errors.Is(running.err, context.DeadlineExceeded)

	return "", cancelled && ctx.Err() == nil, running.err
}

// mint calls the endpoint for the call that owns the mint, stores the token and wakes the calls that wait.
func (r *Retriever) mint(ctx context.Context, mint *tokenMint) (string, error) {
	// The reservation is settled on every exit: when the call panics, the panic goes on, and the calls that wait get an
	// error, so the next call mints again instead of waiting for a mint that never ends.
	completed := false

	defer func() {
		if completed {
			return
		}

		r.mu.Lock()
		mint.err = errMintAborted
		r.minting = nil
		r.mu.Unlock()
		close(mint.done)
	}()

	token, expiresAt, err := r.mintInstallationToken(ctx)
	if err != nil {
		err = fmt.Errorf("github app: failed to mint installation token: %w", err)
	}

	r.mu.Lock()

	if err == nil {
		r.cachedToken = token
		r.tokenExpiresAt = expiresAt
	}

	mint.token, mint.expiresAt, mint.err = token, expiresAt, err
	r.minting = nil
	r.mu.Unlock()

	completed = true

	close(mint.done)

	return token, err
}

// invalidateCachedToken clears the cached installation token so the next call to
// resolveToken mints a fresh one.
func (r *Retriever) invalidateCachedToken() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.cachedToken = ""
	r.tokenExpiresAt = time.Time{}
}

// mintInstallationToken signs a JWT, exchanges it for an installation token, and
// returns the token string and its expiry time.
func (r *Retriever) mintInstallationToken(ctx context.Context) (string, time.Time, error) {
	grant, err := r.mintOnce(ctx)
	if err != nil && r.PrivateKeyFile != "" &&
		(grant.status == http.StatusUnauthorized || grant.status == http.StatusForbidden) {
		// GitHub refused the JWT: the key file may have been replaced without a change of size or time that shows.
		// Read it again, once.
		r.dropParsedKey()

		grant, err = r.mintOnce(ctx)
	}

	return grant.token, grant.expiresAt, err
}

// dropParsedKey makes the next mint read the key again.
func (r *Retriever) dropParsedKey() {
	r.mu.Lock()
	r.parsedKey = nil
	r.mu.Unlock()
}

// mintOnce is one exchange of a JWT for a token.
func (r *Retriever) mintOnce(ctx context.Context) (tokenGrant, error) {
	key, err := r.loadPrivateKey()
	if err != nil {
		return tokenGrant{}, err
	}

	jwt, err := signAppJWT(r.AppID, key)
	if err != nil {
		return tokenGrant{}, err
	}

	parsedURL, err := r.apiURL("app", "installations", strconv.FormatInt(r.InstallationID, 10), "access_tokens")
	if err != nil {
		return tokenGrant{}, err
	}

	// access_tokens answers in JSON, not in the raw format used for file contents.
	header := r.buildHeaders(jwt)
	header.Set("Accept", "application/vnd.github+json")

	r.mu.Lock()
	client := r.httpClient
	r.mu.Unlock()

	resp, err := shared.CallHTTPAPI(ctx, parsedURL.String(), http.MethodPost, "", r.Timeout, header, client)
	if err != nil {
		return tokenGrant{}, fmt.Errorf("request GitHub access token: %w", err)
	}
	defer func() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusCreated {
		// GitHub explains the failure in the body (bad app id, suspended installation, clock skew...).
		//nolint:errcheck // best-effort diagnostic output read
		msg, _ := boundedio.ReadPrefix(resp.Body, maxErrorBodyBytes)

		return tokenGrant{status: resp.StatusCode}, fmt.Errorf("%w %d for installation %d: %s",
			errGithubAppAccessTokens, resp.StatusCode, r.InstallationID, strings.TrimSpace(string(msg)),
		)
	}

	body, err := boundedio.Read(resp.Body, maxTokenBodyBytes)
	if err != nil {
		return tokenGrant{}, fmt.Errorf("read GitHub access token response: %w", err)
	}

	var result installationTokenResponse

	unmarshalErr := json.Unmarshal(body, &result, jsonkit.Lenient())
	if unmarshalErr != nil {
		return tokenGrant{}, fmt.Errorf("github app: failed to parse token response: %w", unmarshalErr)
	}

	if result.Token == "" {
		return tokenGrant{}, errGithubAppTokenResponse
	}

	if result.ExpiresAt.IsZero() {
		return tokenGrant{}, errGithubAppTokenResponseContained
	}

	return tokenGrant{token: result.Token, expiresAt: result.ExpiresAt, status: resp.StatusCode}, nil
}

// loadPrivateKey returns the RSA private key from PrivateKeyFile (preferred) or PrivateKey: PKCS#1 or PKCS#8. The
// key is parsed once and kept while the key file keeps its size and modification time, so a key that is rotated
// in place is used at the next mint; the file is read without the lock.
func (r *Retriever) loadPrivateKey() (*rsa.PrivateKey, error) {
	var (
		pemBytes []byte
		stamp    fileStamp
		err      error
	)

	if r.PrivateKeyFile != "" {
		stamp, err = r.statKeyFile()
		if err != nil {
			return nil, fmt.Errorf("github app: failed to read private key file %s: %w", r.PrivateKeyFile, err)
		}
	}

	r.mu.Lock()
	key := r.parsedKey
	keyStamp := r.keyStamp
	r.mu.Unlock()

	if key != nil && keyStamp == stamp {
		return key, nil
	}

	if r.PrivateKeyFile != "" {
		pemBytes, err = r.readKeyFile()
		if err != nil {
			return nil, fmt.Errorf("github app: failed to read private key file %s: %w", r.PrivateKeyFile, err)
		}
	} else {
		pemBytes = []byte(r.PrivateKey)
	}

	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errGithubAppFailedTo
	}

	key, err = parseRSAKey(block.Bytes)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	r.parsedKey = key
	r.keyStamp = stamp
	r.mu.Unlock()

	return key, nil
}

// statKeyFile returns the size and modification time of PrivateKeyFile, through the FS of the retriever.
func (r *Retriever) statKeyFile() (fileStamp, error) {
	var (
		info fs.FileInfo
		err  error
	)

	if r.FS != nil {
		info, err = fs.Stat(r.FS, r.PrivateKeyFile)
	} else {
		info, err = os.Stat(r.PrivateKeyFile)
	}

	if err != nil {
		return fileStamp{}, fmt.Errorf("stat the file: %w", err)
	}

	return fileStamp{size: info.Size(), modTime: info.ModTime()}, nil
}

// parseRSAKey parses a PKCS#1 key, or a PKCS#8 key that holds an RSA key.
func parseRSAKey(der []byte) (*rsa.PrivateKey, error) {
	key, err := x509.ParsePKCS1PrivateKey(der)
	if err == nil {
		return key, nil
	}

	parsed, pkcs8Err := x509.ParsePKCS8PrivateKey(der)
	if pkcs8Err != nil {
		return nil, fmt.Errorf("github app: failed to parse RSA private key: %w", err)
	}

	rsaKey, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%w: %T", errGithubAppNotRSA, parsed)
	}

	return rsaKey, nil
}

// buildHeaders constructs the HTTP headers for the GitHub API request.
func (*Retriever) buildHeaders(token string) http.Header {
	header := http.Header{}
	header.Add("Accept", "application/vnd.github.raw")
	header.Add("X-Github-Api-Version", "2022-11-28")

	if token != "" {
		header.Add("Authorization", "Bearer "+token)
	}

	return header
}

// checkRateLimit checks if the rate limit has been exceeded.
func (r *Retriever) checkRateLimit() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.rateLimitRemaining <= 0 && clock.Now().Before(r.rateLimitReset) {
		return fmt.Errorf("%w %s", errRateLimitExceededNext, r.rateLimitReset)
	}

	return nil
}

// buildURL constructs the GitHub API URL for retrieving the file.
func (r *Retriever) buildURL(branch string) (string, error) {
	// Validate inputs to prevent path traversal attacks
	if strings.Contains(r.FilePath, "..") {
		return "", errFilepathMustNotContain
	}

	if strings.Contains(r.RepositorySlug, "..") {
		return "", errRepositorySlugMustNot
	}

	parsedURL, err := r.apiURL("repos", r.RepositorySlug, "contents", r.FilePath)
	if err != nil {
		return "", err
	}

	q := parsedURL.Query()
	q.Set("ref", branch)
	parsedURL.RawQuery = q.Encode()

	return parsedURL.String(), nil
}

// apiURL returns the GitHub API base URL (BaseURL or api.github.com) with elem appended to its path.
func (r *Retriever) apiURL(elem ...string) (*url.URL, error) {
	baseURL := r.BaseURL
	if baseURL == "" {
		baseURL = "https://api.github.com"
	}

	parsedURL, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid base URL: %w", urlredact.RedactURLError(err))
	}

	parsedURL.Path = path.Join(append([]string{parsedURL.Path}, elem...)...)

	return parsedURL, nil
}

// checkResponseError checks if the response indicates an error and returns an appropriate error message.
func (*Retriever) checkResponseError(resp *http.Response, rawURL string) error {
	if resp.StatusCode >= http.StatusBadRequest {
		// Collect the headers to add in the error message
		ghHeaders := map[string]string{}

		for name := range resp.Header {
			if strings.HasPrefix(name, "X-") {
				ghHeaders[name] = resp.Header.Get(name)
			}
		}

		return fmt.Errorf("%w %s failed with code %d%s. GitHub Headers: %v",
			errRequestTo, urlredact.RedactURL(rawURL), resp.StatusCode, refText(rawURL), ghHeaders)
	}

	return nil
}

// refText names the branch, tag or commit of a request in an error, as ` for ref "main"`, or nothing without one. The
// URL is shown without its query (which can carry a credential), but the ref is not a secret and an operator needs it
// to tell a missing ref from a missing file.
func refText(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}

	ref := parsed.Query().Get("ref")
	if ref == "" {
		return ""
	}

	return fmt.Sprintf(" for ref %q", ref)
}

func (r *Retriever) updateRateLimit(headers http.Header) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if remaining := headers.Get("X-Ratelimit-Remaining"); remaining != "" {
		remainingInt, err := strconv.Atoi(remaining)
		if err == nil {
			r.rateLimitRemaining = remainingInt
		}
	}

	if reset := headers.Get("X-Ratelimit-Reset"); reset != "" {
		resetInt, err := strconv.ParseInt(reset, 10, 64)
		if err == nil {
			r.rateLimitReset = time.Unix(resetInt, 0)
		}
	}
}

// readKeyFile reads PrivateKeyFile from the FS of the retriever, or from the operating system when it has none.
func (r *Retriever) readKeyFile() ([]byte, error) {
	if r.FS != nil {
		content, err := shared.ReadFile(r.FS, r.PrivateKeyFile)
		if err != nil {
			return nil, fmt.Errorf("read from the FS: %w", err)
		}

		return content, nil
	}

	content, err := shared.ReadFile(nil, r.PrivateKeyFile)
	if err != nil {
		return nil, fmt.Errorf("read the file: %w", err)
	}

	return content, nil
}
