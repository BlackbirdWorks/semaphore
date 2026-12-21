package shared_test

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

const (
	buildingTheHTTPAPI = `building the HTTP API request: parse "[REDACTED]": invalid URL`
)

var (
	errConnectionRefused       = errors.New("connection refused")
	errStoppedAfter10Redirects = errors.New("stopped after 10 redirects")
)

type failingClient struct{}

type redirectRejectingClient struct{ resp *http.Response }

// headerWriterClient is a client that sets a header on the request, as a redirect or an instrumented transport does.
type headerWriterClient struct{}

func (failingClient) Do(req *http.Request) (*http.Response, error) {
	return nil, &url.Error{Op: "Get", URL: req.URL.String(), Err: errConnectionRefused}
}

func TestCallHTTPAPI_ErrorsDoNotLeakURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		url     string
		client  failingClient
		method  string
		wantErr string
	}{
		{
			name: "transport error",
			url: "https://user:" + testsecret.Decode(
				"U0VDUkVUTUFSS0VS",
			) + "@flags.example.com/f?token=" + testsecret.Decode(
				"U0VDUkVUTUFSS0VS",
			),
			method:  http.MethodGet,
			wantErr: `calling the HTTP API: Get "https://flags.example.com/f": connection refused`,
		},
		{
			name:    "unparsable url (invalid port)",
			url:     "https://user:SECRETMARKER",
			method:  http.MethodGet,
			wantErr: buildingTheHTTPAPI,
		},
		{
			name:    "unparsable url (invalid escape)",
			url:     "https://u:" + testsecret.Decode("cA==") + "@h/%zzSECRETMARKER",
			method:  http.MethodGet,
			wantErr: buildingTheHTTPAPI,
		},
		{
			name:    "unparsable url (control character)",
			url:     "https://h/\x7fSECRETMARKER",
			method:  http.MethodGet,
			wantErr: buildingTheHTTPAPI,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resp, err := shared.CallHTTPAPI(context.Background(), tt.url, tt.method, "", 0, nil, tt.client)

			t.Cleanup(func() {
				if resp != nil && resp.Body != nil {
					require.NoError(t, resp.Body.Close())
				}
			})
			require.EqualError(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "SECRETMARKER")
		})
	}
}

func (c redirectRejectingClient) Do(req *http.Request) (*http.Response, error) {
	return c.resp, &url.Error{Op: "Get", URL: req.URL.String(), Err: errStoppedAfter10Redirects}
}

func TestCallHTTPAPI_KeepsResponseOnClientError(t *testing.T) {
	t.Parallel()

	want := &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"/next"}}}
	resp, err := shared.CallHTTPAPI(
		context.Background(),
		"https://user:"+testsecret.Decode(
			"U0VDUkVUTUFSS0VS",
		)+"@flags.example.com/f",
		"",
		"",
		0,
		nil,
		redirectRejectingClient{resp: want},
	)
	require.Error(t, err)
	t.Cleanup(func() {
		if resp != nil && resp.Body != nil {
			require.NoError(t, resp.Body.Close())
		}
	})
	assert.NotContains(t, err.Error(), "SECRETMARKER")
	require.Same(t, want, resp)
}

func (headerWriterClient) Do(req *http.Request) (*http.Response, error) {
	req.Header.Set("X-Added-By-Client", "1")
	req.Header.Del("Authorization")

	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// The header of the caller is not the header of the request: what the client does to the request leaves the map that
// concurrent calls share as it was.
func TestCallHTTPAPI_DoesNotWriteTheHeaderOfTheCaller(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header http.Header
		name   string
	}{
		{name: "one header", header: http.Header{"Authorization": {"Bearer x"}}},
		{name: "two headers", header: http.Header{"Authorization": {"Bearer x"}, "Accept": {"text/plain"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := tt.header.Clone()

			resp, err := shared.CallHTTPAPI(
				t.Context(), "https://flags.example.com/f", http.MethodGet, "", 0, tt.header, headerWriterClient{},
			)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, want, tt.header)
		})
	}
}
