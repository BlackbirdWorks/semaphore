package bitbucketretriever_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/retriever/bitbucketretriever"
)

func TestRetriever_Retrieve_Server(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	unix := func(d time.Duration) string { return strconv.FormatInt(now.Add(d).Unix(), 10) }

	tests := []struct {
		name         string
		header       http.Header
		status       int
		truncate     bool
		wantFirst    string
		wantSecond   string
		wantRequests int32
	}{
		{
			name:         "a spent budget with a reset in the future stops the next call before it is sent",
			header:       http.Header{"X-Ratelimit-Limit": {"0"}, "X-Ratelimit-Reset": {unix(time.Hour)}},
			wantSecond:   "rate limit exceeded. Next call will be after",
			wantRequests: 1,
		},
		{
			name:         "a spent budget whose reset has passed lets the next call go",
			header:       http.Header{"X-Ratelimit-Limit": {"0"}, "X-Ratelimit-Reset": {unix(-time.Hour)}},
			wantRequests: 2,
		},
		{
			name: "headers that are no numbers are ignored",
			header: http.Header{
				"X-Ratelimit-Limit": {"many"}, "X-Ratelimit-Reset": {"soon"}, "X-Ratelimit-Nearlimit": {"maybe"},
			},
			wantRequests: 2,
		},
		{
			name:         "a near-limit warning does not stop calls",
			header:       http.Header{"X-Ratelimit-Nearlimit": {"true"}, "X-Ratelimit-Limit": {"5"}},
			wantRequests: 2,
		},
		{
			name:         "an error status names the request and the X headers",
			header:       http.Header{"X-Request-Id": {"abc"}},
			status:       http.StatusForbidden,
			wantFirst:    "failed with code 403. Bitbucket Headers: map[X-Request-Id:abc]",
			wantSecond:   "failed with code 403. Bitbucket Headers: map[X-Request-Id:abc]",
			wantRequests: 2,
		},
		{
			name:         "a body that ends early is an error",
			truncate:     true,
			wantFirst:    "read Bitbucket response body",
			wantSecond:   "read Bitbucket response body",
			wantRequests: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)

				for name, values := range tt.header {
					w.Header()[name] = values
				}

				if tt.truncate {
					w.Header().Set("Content-Length", "100")
				}

				if tt.status != 0 {
					w.WriteHeader(tt.status)
				}

				_, _ = w.Write([]byte("flag: {}\n"))
			}))
			t.Cleanup(srv.Close)

			ret := bitbucketretriever.Retriever{
				RepositorySlug: "ws/repo", FilePath: "flags.yaml", BaseURL: srv.URL, Timeout: time.Minute,
			}

			for i, want := range []string{tt.wantFirst, tt.wantSecond} {
				got, err := ret.Retrieve(t.Context())

				if want == "" {
					require.NoError(t, err, "call %d", i+1)
					assert.Equal(t, "flag: {}\n", string(got))

					continue
				}

				require.ErrorContains(t, err, want, "call %d", i+1)
				assert.Nil(t, got)
			}

			assert.Equal(t, tt.wantRequests, requests.Load(), "requests that reached the server")
		})
	}
}
