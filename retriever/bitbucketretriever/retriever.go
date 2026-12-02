package bitbucketretriever

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var errRequestTo = errors.New("request to")

var (
	errMissingMandatoryInformationFilePath = errors.New("missing mandatory information filePath")
	errRateLimitExceededNext               = errors.New("rate limit exceeded. Next call will be after")
)

// Retriever is the interface to fetch the flags from Bitbucket.
type Retriever struct {
	rateLimitReset     time.Time
	httpClient         httpclient.HTTPClient
	RepositorySlug     string
	FilePath           string
	Branch             string
	BitBucketToken     string
	BaseURL            string
	Timeout            time.Duration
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

	if (r.rateLimitRemaining <= 0) && clock.Now().Before(r.rateLimitReset) {
		return nil, fmt.Errorf("%w %s", errRateLimitExceededNext, r.rateLimitReset)
	}

	if r.BaseURL == "" {
		r.BaseURL = "https://api.bitbucket.org"
	}

	requestURL := fmt.Sprintf(
		"%s/2.0/repositories/%s/src/%s/%s",
		r.BaseURL,
		r.RepositorySlug,
		branch,
		r.FilePath)

	resp, err := shared.CallHTTPAPI(ctx, requestURL, http.MethodGet, "", r.Timeout, header, r.httpClient)
	if err != nil {
		return nil, fmt.Errorf("fetch Bitbucket file: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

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
			errRequestTo, requestURL, resp.StatusCode, bitbucketHeaders)
	}

	body, err := boundedio.Read(resp.Body, boundedio.DefaultMaxFileBytes)
	if err != nil {
		return nil, fmt.Errorf("read Bitbucket response body: %w", err)
	}

	return body, nil
}

// SetHTTPClient set the HTTP client to use for the API call if you don't want to use the default one.
func (r *Retriever) SetHTTPClient(client httpclient.HTTPClient) {
	r.httpClient = client
}

// updateRateLimit update the rate limit information from the headers to avoid calling the API if
// the rate limit is reached.
func (r *Retriever) updateRateLimit(headers http.Header) {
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
