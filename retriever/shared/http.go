package shared

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// MaxBodyBytes is the largest body or file that a retriever reads: the size of one object of a flag set file store
// ([flagspec.DefaultMaxObjectBytes], 16 MiB). A longer one is an error that matches [boundedio.ErrTooLarge].
const MaxBodyBytes int64 = flagspec.DefaultMaxObjectBytes

const (
	// defaultHTTPTimeout is the timeout of the HTTP requests when none is configured.
	defaultHTTPTimeout = 10 * time.Second
)

var errURLIsAMandatory = errors.New("URL is a mandatory parameter when using httpretriever.Retriever")

// errRequestTo starts the error of a response with an error status.
var errRequestTo = errors.New("request to")

// Request is one HTTP call of a retriever that reads a flag file: see [Fetch].
type Request struct {
	// Client sends the request. A nil client is created with the Timeout, as [CallHTTPAPI] does.
	Client httpclient.HTTPClient
	// Header is sent with the request.
	Header http.Header
	// URL is the address to call. It is mandatory.
	URL string
	// Method is the HTTP method, GET when empty.
	Method string
	// Body is the body of the request, empty by default.
	Body string
	// Timeout bounds the call when no client is given, 10 seconds when not positive.
	Timeout time.Duration
}

// CallHTTPAPI is the default function to make an HTTP call in the retrievers.
func CallHTTPAPI(
	ctx context.Context,
	url, method, body string,
	timeout time.Duration,
	header http.Header,
	httpClient httpclient.HTTPClient,
) (*http.Response, error) {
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
		// a copy: a client or a transport that sets a header on the request must not write the map of the caller, which
		// concurrent calls share
		req.Header = header.Clone()
	}

	if httpClient == nil {
		httpClient = httpclient.WithTimeout(timeout)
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

// Fetch sends the request and returns the body of the response: the call of the HTTP retriever and of the retrievers
// that wrap it. A status of 400 or more is an error that names the URL without its secrets and the status.
func Fetch(ctx context.Context, req *Request) ([]byte, error) {
	resp, err := CallHTTPAPI(ctx, req.URL, req.Method, req.Body, req.Timeout, req.Header, req.Client)
	if err != nil {
		return nil, fmt.Errorf("fetch HTTP flag file: %w", err)
	}
	defer func() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= http.StatusBadRequest {
		return nil, fmt.Errorf("%w %s failed with code %d", errRequestTo, urlredact.RedactURL(req.URL), resp.StatusCode)
	}

	body, err := boundedio.Read(resp.Body, MaxBodyBytes)
	if err != nil {
		return nil, fmt.Errorf("read HTTP response body: %w", err)
	}

	return body, nil
}
