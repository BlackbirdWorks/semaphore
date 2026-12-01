package semaphore_test

import (
	"bufio"
	"cmp"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	resumeKeyQuery = "?apiKey=k"
	resumeSet      = "tenant"
	resumeETag     = "1a2b3c"
	resumeOldETag  = "4d5e6f"
	resumeSentinel = "5e47e1"
	otherSet       = "other-tenant"
	otherETag      = "7a8b9c"
	otherKey       = "other"
)

var errStateLookup = errors.New("flag set lookup failed")

// resolver serves the tenant to the key "k" and to the public, and another tenant, with its own version, to "other".
// A lookup that fails for a key is given in errs.
func resolver(sets map[string]service.FlagSet, errs map[string]error) *mock.Resolver {
	names := map[string]string{"k": resumeSet, "": resumeSet, otherKey: otherSet}
	keyed := make(map[string]mock.KeyedAnswer, len(names))

	for key, name := range names {
		keyed[key] = mock.KeyedAnswer{Set: sets[key], Name: name, Err: errs[key]}
	}

	return &mock.Resolver{Keyed: keyed}
}

func versioned() map[string]service.FlagSet {
	return map[string]service.FlagSet{
		"k":      versionedSet{etag: resumeETag},
		"":       versionedSet{etag: resumeETag},
		otherKey: versionedSet{etag: otherETag},
	}
}

// versionedSet is a flag set that knows the configuration it serves.
type versionedSet struct {
	service.FlagSet

	etag string
}

func (v versionedSet) ConfigETag() string { return v.etag }

func (versionedSet) ConfigModified() time.Time { return time.Unix(1_700_000_000, 0) }

func TestSSEFlagChange_Resume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		manager *mock.Resolver
		stream  string
		query   string
		lastID  string
		// failed is the key whose lookup fails: the handler must have tried it
		failed  string
		wantIDs []string
		// wantStateErrors is the count of failed state lookups that the limiter reports.
		wantStateErrors uint64
	}{
		{
			name: "keyed, behind", manager: resolver(versioned(), nil),
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: []string{resumeETag},
		},
		{
			name: "keyed, up to date", manager: resolver(versioned(), nil),
			query: resumeKeyQuery, lastID: resumeETag, wantIDs: nil,
		},
		{
			name: "public, behind", manager: resolver(versioned(), nil),
			query: "", lastID: resumeOldETag, wantIDs: []string{resumeETag},
		},
		{
			name: "public, up to date", manager: resolver(versioned(), nil),
			query: "", lastID: resumeETag, wantIDs: nil,
		},
		{
			name: "no header", manager: resolver(versioned(), nil),
			query: resumeKeyQuery, lastID: "", wantIDs: nil,
		},
		{
			name: "flag set without versions", manager: resolver(nil, nil),
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: nil,
		},
		{
			name:    "the state of the key of the request",
			manager: resolver(versioned(), nil), stream: otherSet,
			query: "?apiKey=" + otherKey, lastID: resumeETag, wantIDs: []string{otherETag},
		},
		{
			// The stream still connects, serves the sentinel and sends no catch-up (a client of the same flag set
			// that can read the state is not affected); the failure is counted in the limiter, which the metrics read.
			name:    "the lookup of the state fails",
			manager: resolver(versioned(), map[string]error{"k": errStateLookup}),
			query:   resumeKeyQuery, lastID: resumeOldETag, wantIDs: nil, failed: "k", wantStateErrors: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			name := cmp.Or(tt.stream, resumeSet)

			limiter := stream.NewLimiter()
			sseService := stream.NewSSEService(stream.WithLimiter(limiter))
			t.Cleanup(sseService.Close)

			mux := http.NewServeMux()
			mux.Handle(
				getStreamV1Route,
				helper.Handle(controller.NewSSEFlagChange(sseService, tt.manager).Handler, false),
			)

			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
				srv.URL+"/stream/v1/sse/flag/change"+tt.query, http.NoBody)
			require.NoError(t, err)

			if tt.lastID != "" {
				req.Header.Set("Last-Event-ID", tt.lastID)
			}

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			t.Cleanup(func() { _ = resp.Body.Close() })
			require.Equal(t, http.StatusOK, resp.StatusCode)

			scanner := bufio.NewScanner(resp.Body)
			require.True(t, scanner.Scan())
			require.Equal(t, ": connected", scanner.Text())

			// the sentinel ends the list: the catch-up, when there is one, was written before it
			require.NoError(t, sseService.BroadcastConfigChange(name, stream.ConfigIdentity{ETag: resumeSentinel}))

			var ids []string

			for scanner.Scan() {
				id, ok := strings.CutPrefix(scanner.Text(), "id: ")
				if !ok {
					continue
				}

				if id == resumeSentinel {
					break
				}

				ids = append(ids, id)
			}

			assert.Equal(t, tt.wantIDs, ids)

			assert.Equal(t, tt.wantStateErrors, limiter.Stats().ResumeStateErrors, "the failed state lookups")

			if tt.failed != "" {
				assert.Positive(t, tt.manager.FlagSetLookups(tt.failed), "the state of the key was read")
			}
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (v versionedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Versioned: v}
}
