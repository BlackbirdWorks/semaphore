package httpstore

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// BitbucketDefaultEndpoint is the API of bitbucket.org; the API path /2.0 is added to it.
	BitbucketDefaultEndpoint = "https://api.bitbucket.org"
	// BitbucketDefaultBranch is the branch that is read when none is set.
	BitbucketDefaultBranch = "main"
)

// ErrBitbucketSlug is the cause of a repository slug that is not workspace/repo.
var ErrBitbucketSlug = errors.New("objectstore: expected a bitbucket repository slug of the form workspace/repo")

// BitbucketConfig is the setting of a [Store] on the source API of Bitbucket Cloud, see [BitbucketConfig.StoreConfig].
type BitbucketConfig struct {
	// Tracing are the OpenTelemetry providers: every request has a client span (see [Config.Tracing]).
	Tracing tracing.Providers
	// Now is the clock of the wait after a rate limit answer; nil means the clock of the module.
	Now func() time.Time `json:"-" yaml:"-"`
	// Token is the access token (a repository or workspace access token with read access to the repository). Empty
	// reads public repositories without one. It is sent to the endpoint only, never to another host.
	Token storekit.Secret
	// RepositorySlug is workspace/repo.
	RepositorySlug string
	// Branch is the branch, tag or commit that is read. Empty means [BitbucketDefaultBranch].
	Branch string
	// Endpoint is the address of the API without /2.0. Empty means [BitbucketDefaultEndpoint].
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

// StoreConfig checks the setting and returns the [Config] of the [Store] that reads the source API of the repository
// and the branch: GET <endpoint>/2.0/repositories/<workspace>/<repo>/src/<branch>/<path>. The branch is one path
// segment (a "/" in it is %2F) and every element of the file path is one segment too. The ETag is the validator when
// Bitbucket sends one; the digest of the body keeps an unchanged file unchanged otherwise. A 429 is a throttling
// answer and the store sends no request before the reset time it gives (see [Store]); so is a count of requests that
// remain, read in X-RateLimit-Limit as GO Feature Flag does, of zero or less. A key that is a directory is refused
// with [ErrHTTPDirectory] when the body has the shape of the listing of Bitbucket. A redirect to another origin is
// not followed, so the token never leaves the endpoint.
func (cfg *BitbucketConfig) StoreConfig() (*Config, error) {
	if !storekit.ValidRepositorySlug(cfg.RepositorySlug) {
		return nil, ErrBitbucketSlug
	}

	workspace, repo, _ := strings.Cut(cfg.RepositorySlug, "/")

	base := strings.TrimRight(positiveString(cfg.Endpoint, BitbucketDefaultEndpoint), "/") + "/2.0/repositories/" +
		url.PathEscape(workspace) + "/" + url.PathEscape(repo) + "/src/" +
		url.PathEscape(positiveString(cfg.Branch, BitbucketDefaultBranch))

	headers := HTTPHeaders{}
	if !cfg.Token.IsZero() {
		headers["Authorization"] = "Bearer " + cfg.Token.Reveal()
	}

	return &Config{
		Tracing:          cfg.Tracing,
		Headers:          headers,
		BaseURL:          base,
		RateLimitHeaders: true,
		// GO Feature Flag reads X-RateLimit-Limit as the count of requests that remain
		RemainingHeaders: []string{"X-RateLimit-Limit"},
		// a file is served with any media type, so a directory is told by the shape of its listing
		ListingBody:     isBitbucketListing,
		Now:             cfg.Now,
		CABundlePEM:     cfg.CABundlePEM,
		ConnectTimeout:  cfg.ConnectTimeout,
		HeaderTimeout:   cfg.HeaderTimeout,
		RequestTimeout:  cfg.RequestTimeout,
		MinTLSVersion:   cfg.MinTLSVersion,
		MaxRedirects:    -1,
		DialContext:     nil,
		RoundTripper:    nil,
		Authorize:       nil,
		Reject:          nil,
		Client:          nil,
		Accept:          "",
		Query:           "",
		DirectoryMedia:  "",
		KeySuffix:       "",
		RateLimitPrefix: "",
		MaxRetryAfter:   0,
		AllowCleartext:  false,
		KeyAsSegment:    false,
	}, nil
}

// bitbucketEntry is one entry of the listing of a directory.
type bitbucketEntry struct {
	Type string `json:"type"`
}

// isBitbucketListing reports the paginated listing that the source API documents for a directory: a JSON object with
// a number pagelen and a list values of entries whose type is commit_file or commit_directory. A flag file is a map of
// flag names to flag objects, and an entry of this kind has no flag shape, so no valid flag file matches.
func isBitbucketListing(body []byte) bool {
	if !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) {
		return false
	}

	var page struct {
		Pagelen *int              `json:"pagelen"`
		Values  *[]bitbucketEntry `json:"values"`
	}

	err := jsonv2.Unmarshal(body, &page, jsonkit.Lenient())
	if err != nil || page.Pagelen == nil || page.Values == nil {
		return false
	}

	for _, entry := range *page.Values {
		if !strings.HasPrefix(entry.Type, "commit_") {
			return false
		}
	}

	return true
}
