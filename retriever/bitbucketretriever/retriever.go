package bitbucketretriever

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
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

const (
	slugPartCount     = 2
	asciiControlLimit = 0x20
	asciiDEL          = 0x7f
)

var (
	errRequestTo                           = errors.New("request to")
	errMissingMandatoryInformationFilePath = errors.New("missing mandatory information filePath")
	errRateLimitExceededNext               = errors.New("rate limit exceeded. Next call will be after")
	errInvalidRepositorySlug               = errors.New("invalid Bitbucket repositorySlug")
	errInvalidBranch                       = errors.New("invalid Bitbucket branch")
	errInvalidFilePath                     = errors.New("invalid Bitbucket filePath")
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

	requestURL, err := r.buildRequestURL(branch)
	if err != nil {
		return nil, err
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

func escapeSlug(slug string) (string, error) {
	if hasUnsafeURLChars(slug) {
		return "", errInvalidRepositorySlug
	}

	parts := strings.Split(slug, "/")
	if len(parts) != slugPartCount {
		return "", errInvalidRepositorySlug
	}

	for i, part := range parts {
		escaped, err := escapeOneSegment(part, errInvalidRepositorySlug)
		if err != nil {
			return "", err
		}

		parts[i] = escaped
	}

	return strings.Join(parts, "/"), nil
}

// escapePathSegments splits a branch or filePath on "/", skipping empty segments to normalize repeated and trailing
// slashes, and validates and escapes each remaining segment via escapeOneSegment.
func escapePathSegments(raw string, sentinel error) (string, error) {
	if raw == "" || hasUnsafeURLChars(raw) {
		return "", sentinel
	}

	parts := strings.Split(raw, "/")
	out := make([]string, 0, len(parts))

	for _, part := range parts {
		if part == "" {
			continue
		}

		escaped, err := escapeOneSegment(part, sentinel)
		if err != nil {
			return "", err
		}

		out = append(out, escaped)
	}

	if len(out) == 0 {
		return "", sentinel
	}

	return strings.Join(out, "/"), nil
}

// escapeOneSegment accepts a literal or single-level percent-encoded path segment, rejects empty segments, traversal
// ("." or ".."), decoded slashes, backslashes, and control bytes, and returns the canonically percent-escaped segment.
// Percent-encoded punctuation such as %23 and %3F is preserved as path data and re-escaped by [url.PathEscape].
func escapeOneSegment(part string, sentinel error) (string, error) {
	if part == "" {
		return "", sentinel
	}

	decoded := part

	unescaped, err := url.PathUnescape(part)
	if err == nil {
		decoded = unescaped
	}

	if decoded == "" || decoded == "." || decoded == ".." || hasUnsafeDecodedChars(decoded) {
		return "", sentinel
	}

	return url.PathEscape(decoded), nil
}

func hasUnsafeURLChars(s string) bool {
	for i := range len(s) {
		b := s[i]
		if b < asciiControlLimit || b == asciiDEL || b == '?' || b == '#' || b == '\\' {
			return true
		}
	}

	return false
}

func hasUnsafeDecodedChars(s string) bool {
	for i := range len(s) {
		b := s[i]
		if b < asciiControlLimit || b == asciiDEL || b == '/' || b == '\\' {
			return true
		}
	}

	return false
}

func (r *Retriever) buildRequestURL(branch string) (string, error) {
	slugPath, err := escapeSlug(r.RepositorySlug)
	if err != nil {
		return "", err
	}

	branchPath, err := escapePathSegments(branch, errInvalidBranch)
	if err != nil {
		return "", err
	}

	filePath, err := escapePathSegments(strings.TrimLeft(r.FilePath, "/"), errInvalidFilePath)
	if err != nil {
		return "", err
	}

	// the configuration is read, never written: the default is no setting of the retriever
	baseURL := r.BaseURL
	if baseURL == "" {
		baseURL = "https://api.bitbucket.org"
	}

	baseURL = strings.TrimRight(baseURL, "/")

	return fmt.Sprintf(
		"%s/2.0/repositories/%s/src/%s/%s",
		baseURL,
		slugPath,
		branchPath,
		filePath,
	), nil
}
