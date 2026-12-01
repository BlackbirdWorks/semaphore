package shared

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	// defaultHTTPTimeout is the timeout of the HTTP requests when none is configured.
	defaultHTTPTimeout = 10 * time.Second
)

var (
	errURLIsAMandatory = errors.New("URL is a mandatory parameter when using httpretriever.Retriever")
)

// CallHTTPAPI is the default function to make an HTTP call in the retrievers.
func CallHTTPAPI(
	ctx context.Context,
	url, method, body string,
	timeout time.Duration,
	header http.Header,
	httpClient httpclient.HTTPClient) (*http.Response, error) {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}

	if url == "" {
		return nil, errURLIsAMandatory
	}

	if method == "" {
		method = http.MethodGet
	}

	ctx = nilguard.ContextOrBackground(ctx)

	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("building the HTTP API request: %w", urlredact.RedactURLError(err))
	}

	// Add header if some are passed
	if len(header) > 0 {
		req.Header = header
	}

	if httpClient == nil {
		httpClient = httpclient.HTTPClientWithTimeout(timeout)
	}

	// API call
	resp, err := httpClient.Do(req)
	if err != nil {
		// http.Client.Do can return a non-nil response (body already closed) together with an error when
		// CheckRedirect fails: keep it so the callers still see the status and the headers.
		return resp, fmt.Errorf("calling the HTTP API: %w", urlredact.RedactURLError(err))
	}

	return resp, nil
}
