package bitbucketretriever

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var errRequestTo = errors.New("request to")

var (
	errMissingMandatoryInformationFilePath = errors.New("missing mandatory information filePath")
	errRateLimitExceededNext               = errors.New("rate limit exceeded. Next call will be after")
)

// Retriever is the interface to fetch the flags from Bitbucket.
type Retriever struct {
	rateLimitReset time.Time
	httpClient     httpclient.HTTPClient
	RepositorySlug string
	FilePath       string
	Branch         string
	BitBucketToken string
	BaseURL        string
	Timeout        time.Duration
	// mu guards httpClient and the rate limit state: a poll and a forced refresh can call Retrieve at the same time.
	mu                 sync.Mutex
	rateLimitRemaining int
	rateLimitNearLimit bool
}

// Retrieve get the content of the file from the Bitbucket API.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	if r.FilePath == "" || r.RepositorySlug == "" {
		return nil, fmt.Errorf("%w=%s, repositorySlug=%s", errMissingMandatoryInformationFilePath,
			r.FilePath,
			r.RepositorySlug,
		)
	}

	header := http.Header{}
	header.Add("Accept", "application/json")

	branch := r.Branch
	if branch == "" {
		branch = "main"
	}

	if r.BitBucketToken != "" {
		header.Add("Authorization", "Bearer "+r.BitBucketToken)
	}

	r.mu.Lock()
	rateLimitReset, rateLimitRemaining, httpClient := r.rateLimitReset, r.rateLimitRemaining, r.httpClient
	r.mu.Unlock()

	if (rateLimitRemaining <= 0) && clock.Now().Before(rateLimitReset) {
		return nil, fmt.Errorf("%w %s", errRateLimitExceededNext, rateLimitReset)
	}

	// the configuration is read, never written: the default is no setting of the retriever
	baseURL := r.BaseURL
	if baseURL == "" {
		baseURL = "https://api.bitbucket.org"
	}

	requestURL := fmt.Sprintf(
		"%s/2.0/repositories/%s/src/%s/%s",
		baseURL,
		r.RepositorySlug,
		branch,
		r.FilePath)

	resp, err := shared.CallHTTPAPI(ctx, requestURL, http.MethodGet, "", r.Timeout, header, httpClient)
	if err != nil {
		return nil, fmt.Errorf("fetch Bitbucket file: %w", err)
	}
	defer func() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()
	}()

	r.updateRateLimit(resp.Header)

	if resp.StatusCode >= http.StatusBadRequest {
		// Collect the headers to add in the error message
		bitbucketHeaders := map[string]string{}

		for name := range resp.Header {
			if strings.HasPrefix(name, "X-") {
				bitbucketHeaders[name] = resp.Header.Get(name)
			}
		}

		return nil, fmt.Errorf("%w %s failed with code %d. Bitbucket Headers: %v",
			errRequestTo, urlredact.RedactURL(requestURL), resp.StatusCode, bitbucketHeaders)
	}

	body, err := boundedio.Read(resp.Body, shared.MaxBodyBytes)
	if err != nil {
		return nil, fmt.Errorf("read Bitbucket response body: %w", err)
	}

	return body, nil
}

// SetHTTPClient set the HTTP client to use for the API call if you don't want to use the default one.
func (r *Retriever) SetHTTPClient(client httpclient.HTTPClient) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.httpClient = client
}

// updateRateLimit update the rate limit information from the headers to avoid calling the API if
// the rate limit is reached.
func (r *Retriever) updateRateLimit(headers http.Header) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if remaining := headers.Get("X-Ratelimit-Limit"); remaining != "" {
		remainingInt, err := strconv.Atoi(remaining)
		if err == nil {
			r.rateLimitRemaining = remainingInt
		}
	}

	if nearLimit := headers.Get("X-Ratelimit-Nearlimit"); nearLimit != "" {
		nearLimitBool, err := strconv.ParseBool(nearLimit)
		if err == nil {
			r.rateLimitNearLimit = nearLimitBool
		}
	}

	if reset := headers.Get("X-Ratelimit-Reset"); reset != "" {
		resetInt, err := strconv.ParseInt(reset, 10, 64)
		if err == nil {
			r.rateLimitReset = time.Unix(resetInt, 0)
		}
	}
}
