package gitlabretriever

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var (
	errMissingMandatoryInformationFilePath = errors.New("missing mandatory information filePath")
	errInvalidRepositorySlug               = errors.New("invalid GitLab repositorySlug")
	errInvalidFilePath                     = errors.New("invalid GitLab filePath")
)

// Retriever is a configuration struct for a GitHub retriever.
type Retriever struct {
	// httpClient is the http.Client if you want to override it.
	httpClient httpclient.HTTPClient
	// Branch is the name of the GITLAB branch where to download the file
	// default: main
	Branch string // default is main
	// FilePath is the location of your file in the repository
	FilePath string
	// GitlabToken is the token to use when downloading the file
	GitlabToken string
	// RepositorySlug is the name of your repository in your gitlab instance
	// ex: thomaspoignant/go-feature-flag
	RepositorySlug string
	// BaseURL is the DNS of your GITLAB installation.
	// default: https://gitlab.com
	BaseURL string
	// Timeout is the time before we timeout while retrieving the flag file.
	// default: 10 seconds
	Timeout time.Duration
	// mu guards httpClient: Retrieve and SetHTTPClient may run together.
	mu sync.Mutex
}

// Retrieve is the function in charge of fetching the flag configuration.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	if r.FilePath == "" || r.RepositorySlug == "" {
		return nil, fmt.Errorf("%w=%s, repositorySlug=%s", errMissingMandatoryInformationFilePath,
			r.FilePath,
			r.RepositorySlug,
		)
	}

	if hasTraversalSegment(r.RepositorySlug) {
		return nil, errInvalidRepositorySlug
	}

	if hasTraversalSegment(r.FilePath) {
		return nil, errInvalidFilePath
	}

	branch := r.Branch
	if branch == "" {
		branch = "main"
	}

	// the configuration is read, never written: the default is no setting of the retriever
	baseURL := r.BaseURL
	if baseURL == "" {
		baseURL = "https://gitlab.com"
	}

	baseURL = strings.TrimRight(baseURL, "/")

	path := strings.Join([]string{
		baseURL, "api/v4/projects",
		escapePathSegment(r.RepositorySlug),
		"repository/files",
		escapePathSegment(r.FilePath), "raw"}, "/")

	parsedURL, err := url.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("impossible to parse the url %w", urlredact.RedactURLError(err))
	}

	rawQuery := parsedURL.Query()
	rawQuery.Set("ref", branch)
	parsedURL.RawQuery = rawQuery.Encode()

	// add header for Gitlab Token if specified
	header := http.Header{}
	if r.GitlabToken != "" {
		header.Add("Private-Token", r.GitlabToken)
	}

	r.mu.Lock()
	client := r.httpClient
	r.mu.Unlock()

	if client == nil {
		client = httpclient.NewHTTPClient(r.Timeout, nil)
	}

	content, err := shared.Fetch(ctx, &shared.Request{
		Client: client, Header: header, URL: parsedURL.String(), Method: http.MethodGet, Timeout: r.Timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("retrieve GitLab file: %w", err)
	}

	return content, nil
}

// escapePathSegment encodes s as a single URL path segment, as expected by the GitLab API.
// [url.PathEscape] leaves "+" as is, but some servers and proxies decode it as a space,
// so we keep encoding it as "%2B".
func escapePathSegment(s string) string {
	return strings.ReplaceAll(url.PathEscape(s), "+", "%2B")
}

func hasTraversalSegment(raw string) bool {
	for part := range strings.SplitSeq(raw, "/") {
		if part == "." || part == ".." {
			return true
		}
	}

	return strings.ContainsRune(raw, '\x00')
}

// SetHTTPClient is here if you want to override the default [http.Client] we are using.
// It is also used for the tests.
func (r *Retriever) SetHTTPClient(client httpclient.HTTPClient) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.httpClient = client
}
