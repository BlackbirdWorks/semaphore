package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

const bodyStreamShare = `{"message":"Too many open streams for this caller, retry later"}` + "\n"

// keySource is the keys of a relay: every key it was given is accepted.
type keySource struct{ authentication bool }

func (k keySource) AuthenticationEnabled() bool { return k.authentication }
func (keySource) KeyExists(string) bool         { return true }
func (keySource) AdminKeyExists(string) bool    { return false }

// One caller that holds its share does not take the streams of the others, and its refusal says so: another body than
// the refusal of the cap, and another reason in the stats.
func TestStreamLimiter_Callers(t *testing.T) {
	t.Parallel()

	type request struct {
		key        string
		wantStatus int
		wantBody   string
	}

	tests := []struct {
		name          string
		keys          service.APIKeys
		requests      []request
		wantRefused   map[stream.Reason]uint64
		wantKeys      int64
		wantAnonymous int64
	}{
		{
			name: "a key over its share is refused, another key is served",
			keys: service.NewAPIKeysFrom(keySource{authentication: true}),
			requests: []request{
				{key: "key-a", wantStatus: http.StatusOK},
				{key: "key-a", wantStatus: http.StatusServiceUnavailable, wantBody: bodyStreamShare},
				{key: "key-b", wantStatus: http.StatusOK},
			},
			wantRefused: map[stream.Reason]uint64{stream.ReasonKeyCap: 1},
			wantKeys:    2,
		},
		{
			name: "the callers without a key share one limit",
			keys: service.NewAPIKeysFrom(keySource{authentication: true}),
			requests: []request{
				{wantStatus: http.StatusOK},
				{wantStatus: http.StatusServiceUnavailable, wantBody: bodyStreamShare},
				{key: "key-a", wantStatus: http.StatusOK},
			},
			wantRefused:   map[stream.Reason]uint64{stream.ReasonAnonymousCap: 1},
			wantKeys:      1,
			wantAnonymous: 1,
		},
		{
			name: "without API keys only the cap of the replica applies",
			keys: service.APIKeys{},
			requests: []request{
				{key: "key-a", wantStatus: http.StatusOK},
				{key: "key-a", wantStatus: http.StatusOK},
				{wantStatus: http.StatusOK},
				{wantStatus: http.StatusServiceUnavailable, wantBody: bodyStreamCap},
			},
			wantRefused: map[stream.Reason]uint64{stream.ReasonCap: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// a cap of 4: a share of 2 for a key and 1 for the callers without a key
			limiter := stream.NewLimiter(stream.WithMaxStreams(4), stream.WithMaxStreamsPerKey(1),
				stream.WithMaxAnonymousStreams(1))
			if !tt.keys.AuthenticationEnabled() {
				limiter = stream.NewLimiter(stream.WithMaxStreams(3))
			}

			// a served stream stays open until the test ends
			release := make(chan struct{})
			started := make(chan struct{})

			var open sync.WaitGroup

			t.Cleanup(func() {
				close(release)
				open.Wait()
			})

			wrapped := middleware.StreamLimiter(limiter, stream.TransportSSE, tt.keys)(
				http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
					started <- struct{}{}

					<-release
				}))

			for _, r := range tt.requests {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stream", http.NoBody)
				if r.key != "" {
					req.Header.Set("X-API-Key", r.key)
				}

				rec := httptest.NewRecorder()

				if r.wantStatus == http.StatusOK {
					open.Go(func() { wrapped.ServeHTTP(rec, req) })
					<-started

					continue
				}

				wrapped.ServeHTTP(rec, req)
				assert.Equal(t, r.wantStatus, rec.Code, r.key)
				assert.Equal(t, r.wantBody, rec.Body.String(), r.key)
			}

			stats := limiter.Stats()
			for reason, want := range tt.wantRefused {
				assert.Equal(t, want, stats.Refused[stream.TransportSSE][reason], reason.String())
			}

			assert.Equal(t, tt.wantKeys, stats.Keys)
			assert.Equal(t, tt.wantAnonymous, stats.Anonymous)
		})
	}
}
