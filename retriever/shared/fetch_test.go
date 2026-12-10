package shared_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever/shared"
)

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func (brokenBody) Close() error { return nil }

type bodyClient struct{ body io.ReadCloser }

func (c bodyClient) Do(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: c.body}, nil
}

func TestFetch(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/echo":
			_, _ = w.Write([]byte(r.Method + " " + r.Header.Get("X-Token") + " " + readAll(r.Body)))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	tests := []struct {
		name    string
		want    string
		wantErr string
		req     shared.Request
	}{
		{
			name: "default client, default method",
			req:  shared.Request{URL: server.URL + "/echo", Header: http.Header{"X-Token": {"t1"}}},
			want: "GET t1 ",
		},
		{
			name: "method and body",
			req:  shared.Request{URL: server.URL + "/echo", Method: http.MethodPost, Body: "payload"},
			want: "POST  payload",
		},
		{
			name: "given client",
			req:  shared.Request{URL: server.URL + "/echo", Client: server.Client()},
			want: "GET  ",
		},
		{
			name:    "error status names the URL without its secrets",
			req:     shared.Request{URL: server.URL + "/missing?token=" + testsecret.Decode("U0VDUkVUTUFSS0VS")},
			wantErr: "request to " + server.URL + "/missing failed with code 404",
		},
		{
			name:    "no url",
			req:     shared.Request{},
			wantErr: "fetch HTTP flag file: URL is a mandatory parameter when using httpretriever.Retriever",
		},
		{
			name:    "call error",
			req:     shared.Request{URL: "https://flags.example.com/f", Client: failingClient{}},
			wantErr: `fetch HTTP flag file: calling the HTTP API: Get "https://flags.example.com/f": connection refused`,
		},
		{
			name:    "body that cannot be read",
			req:     shared.Request{URL: "https://flags.example.com/f", Client: bodyClient{body: brokenBody{}}},
			wantErr: "read HTTP response body: unexpected EOF",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := shared.Fetch(context.Background(), &tt.req)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantErr, err.Error())

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

func readAll(r io.Reader) string {
	var sb strings.Builder

	_, _ = io.Copy(&sb, r)

	return sb.String()
}
