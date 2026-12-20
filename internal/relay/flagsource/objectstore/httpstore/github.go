package httpstore

import (
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// GitHubDefaultEndpoint is the API of github.com.
	GitHubDefaultEndpoint = "https://api.github.com"
	// GitHubDefaultBranch is the branch that is read when none is set.
	GitHubDefaultBranch = "main"
	// ghRawMedia asks for the bytes of the file, not the JSON document of the contents API.
	ghRawMedia   = "application/vnd.github.raw"
	ghAPIVersion = "2022-11-28"
)

// ErrGitHubSlug is the cause of a repository slug that is not owner/repo.
var ErrGitHubSlug = errors.New("objectstore: expected a github repository slug of the form owner/repo")

// GitHubConfig is the setting of a [Store] on the contents API of GitHub, see [GitHubConfig.StoreConfig].
type GitHubConfig struct {
	// Tracing are the OpenTelemetry providers: every request has a client span (see [Config.Tracing]).
	Tracing tracing.Providers
	// Now is the clock of the wait after a rate limit answer and of the App tokens; nil means the clock of the module.
	Now func() time.Time `json:"-" yaml:"-"`
	// Branch is the branch, tag or commit that is read. Empty means [GitHubDefaultBranch].
	Branch string
	// Token is the access token (a personal access token, fine-grained with read access to Contents). Empty reads
	// public repositories without one. It is sent to the endpoint only, never to another host.
	Token storekit.Secret
	// Endpoint is the API address, for GitHub Enterprise Server https://host/api/v3. Empty means [GitHubDefaultEndpoint].
	Endpoint string
	// AppPrivateKey, AppID and InstallationID set GitHub App authentication instead of Token: the store signs a JWT
	// with the key (PEM, PKCS#1 or PKCS#8), exchanges it for an installation token with read access to Contents at
	// the Endpoint and renews that token in memory before it expires. Exactly one of Token and the three App settings
	// may be set, and the three go together, else [ErrGitHubAuth].
	AppPrivateKey storekit.Secret
	// RepositorySlug is owner/repo.
	RepositorySlug string
	// CABundlePEM holds certificate authorities trusted in addition to the system roots.
	CABundlePEM []byte
	// InstallationID and AppID are the numbers of the installation and of the GitHub App.
	InstallationID int64
	AppID          int64
	// ConnectTimeout, HeaderTimeout and RequestTimeout are the timeouts of [Config].
	ConnectTimeout time.Duration
	HeaderTimeout  time.Duration
	RequestTimeout time.Duration
	// MinTLSVersion is a tls.Version constant; zero means TLS 1.2.
	MinTLSVersion uint16
}

// StoreConfig checks the setting and returns the [Config] of the [Store] that reads the contents API of the repository
// and the branch. The ETag of GitHub is the validator: an unchanged file costs a 304, which GitHub does not count
// against the rate limit. A 403 or 429 that says the request limit is used up is a retryable throttling answer, not a
// refusal, and the store sends no request before the reset time it gives (see [Store]). A key that is a directory is
// refused with [ErrHTTPDirectory]. A redirect to another origin is not followed, so the token never leaves the
// endpoint.
func (cfg *GitHubConfig) StoreConfig() (*Config, error) {
	if !storekit.ValidRepositorySlug(cfg.RepositorySlug) {
		return nil, ErrGitHubSlug
	}

	owner, repo, _ := strings.Cut(cfg.RepositorySlug, "/")

	branch := cfg.Branch
	if branch == "" {
		branch = GitHubDefaultBranch
	}

	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = GitHubDefaultEndpoint
	}

	base := strings.TrimRight(endpoint, "/") + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) +
		"/contents"

	headers := HTTPHeaders{"X-GitHub-Api-Version": ghAPIVersion}
	if !cfg.Token.IsZero() {
		headers["Authorization"] = "Bearer " + cfg.Token.Reveal()
	}

	var tokens *GitHubAppTokens

	if cfg.AppID != 0 || cfg.InstallationID != 0 || !cfg.AppPrivateKey.IsZero() {
		var err error

		tokens, err = cfg.appAuthorizer(strings.TrimRight(endpoint, "/"))
		if err != nil {
			return nil, err
		}
	}

	out := &Config{
		Tracing:          cfg.Tracing,
		Headers:          headers,
		BaseURL:          base,
		Accept:           ghRawMedia,
		Query:            url.Values{"ref": {branch}}.Encode(),
		RateLimitHeaders: true,
		// a directory is answered with the JSON listing, whatever Accept asked for; a file is served as raw
		DirectoryMedia:   "application/json",
		Now:              cfg.Now,
		CABundlePEM:      cfg.CABundlePEM,
		ConnectTimeout:   cfg.ConnectTimeout,
		HeaderTimeout:    cfg.HeaderTimeout,
		RequestTimeout:   cfg.RequestTimeout,
		MinTLSVersion:    cfg.MinTLSVersion,
		MaxRedirects:     -1,
		DialContext:      nil,
		RoundTripper:     nil,
		Authorize:        nil,
		Reject:           nil,
		ListingBody:      nil,
		Client:           nil,
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		MaxRetryAfter:    0,
		AllowCleartext:   false,
		KeyAsSegment:     false,
	}

	if tokens != nil {
		out.Authorize, out.Reject = tokens.Authorize, tokens.Reject
	}

	return out, nil
}

// appAuthorizer checks that the token is not set next to the App settings, and that the App settings are whole. It
// returns the source of the installation tokens.
func (cfg *GitHubConfig) appAuthorizer(endpoint string) (*GitHubAppTokens, error) {
	if !cfg.Token.IsZero() {
		return nil, ErrGitHubAuth
	}

	tokens, err := NewGitHubAppTokens(GitHubAppConfig{
		Endpoint:       endpoint,
		PrivateKey:     cfg.AppPrivateKey,
		AppID:          cfg.AppID,
		InstallationID: cfg.InstallationID,
	}, WithClock(cfg.Now))
	if err != nil {
		return nil, err
	}

	return tokens, nil
}
