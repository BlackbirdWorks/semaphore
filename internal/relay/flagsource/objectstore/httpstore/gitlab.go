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
	// GitLabDefaultEndpoint is the address of gitlab.com; the API path /api/v4 is added to it.
	GitLabDefaultEndpoint = "https://gitlab.com"
	// GitLabDefaultBranch is the branch that is read when none is set.
	GitLabDefaultBranch = "main"
	// glTokenHeader carries the access token.
	glTokenHeader = "PRIVATE-TOKEN"
	// glRateLimitPrefix starts the names of the rate limit headers of GitLab (RateLimit-Remaining, RateLimit-Reset).
	glRateLimitPrefix = "RateLimit-"
)

// ErrGitLabSlug is the cause of a project slug that is not group/project (nested groups allowed).
var ErrGitLabSlug = errors.New("objectstore: expected a gitlab project slug of the form group/project")

// GitLabConfig is the setting of a [Store] on the repository files API of GitLab, see [GitLabConfig.StoreConfig].
type GitLabConfig struct {
	// Tracing are the OpenTelemetry providers: every request has a client span (see [Config.Tracing]).
	Tracing tracing.Providers
	// Now is the clock of the wait after a rate limit answer; nil means the clock of the module.
	Now func() time.Time `json:"-" yaml:"-"`
	// Token is the access token (a project, group or personal access token with the read_repository scope). Empty reads
	// public projects without one. It is sent to the endpoint only, never to another host.
	Token storekit.Secret
	// RepositorySlug is the path of the project: group/project, or group/subgroup/project, or a numeric project ID.
	RepositorySlug string
	// Branch is the branch, tag or commit that is read. Empty means [GitLabDefaultBranch].
	Branch string
	// Endpoint is the address of GitLab without /api/v4, for a self-managed instance https://host or
	// https://host/gitlab. Empty means [GitLabDefaultEndpoint].
	Endpoint string
	// CABundlePEM holds certificate authorities trusted in addition to the system roots.
	CABundlePEM []byte
	// ConnectTimeout, HeaderTimeout and RequestTimeout are the timeouts of [Config].
	ConnectTimeout time.Duration
	HeaderTimeout  time.Duration
	RequestTimeout time.Duration
	// MinTLSVersion is a tls.Version constant; zero means TLS 1.2.
	MinTLSVersion uint16
}

// StoreConfig checks the setting and returns the [Config] of the [Store] that reads the raw files of the project and
// the branch: GET <endpoint>/api/v4/projects/<slug>/repository/files/<path>/raw?ref=<branch>, where the slug and the
// path are each one path segment (every "/" is %2F). The ETag of GitLab is the validator; when a server does not
// answer a conditional request with 304, the digest of the body keeps an unchanged file unchanged. A 429 is a
// throttling answer and the store sends no request before the reset time it gives (see [Store]). A redirect to
// another origin is not followed, so the token never leaves the endpoint.
func (cfg *GitLabConfig) StoreConfig() (*Config, error) {
	if !storekit.ValidProjectSlug(cfg.RepositorySlug) {
		return nil, ErrGitLabSlug
	}

	branch := cfg.Branch
	if branch == "" {
		branch = GitLabDefaultBranch
	}

	base := strings.TrimRight(positiveString(cfg.Endpoint, GitLabDefaultEndpoint), "/") + "/api/v4/projects/" +
		url.PathEscape(cfg.RepositorySlug) + "/repository/files"

	headers := HTTPHeaders{}
	if !cfg.Token.IsZero() {
		headers[glTokenHeader] = cfg.Token.Reveal()
	}

	return &Config{
		Tracing:          cfg.Tracing,
		Headers:          headers,
		BaseURL:          base,
		Query:            url.Values{"ref": {branch}}.Encode(),
		KeySuffix:        "/raw",
		KeyAsSegment:     true,
		RateLimitHeaders: true,
		RateLimitPrefix:  glRateLimitPrefix,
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
		Accept:           "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		MaxRetryAfter:    0,
		AllowCleartext:   false,
	}, nil
}
