package semaphore_test

import (
	"bufio"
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
)

const (
	resumeKeyQuery = "?apiKey=k"
	resumeSet      = "tenant"
	resumeETag     = "1a2b3c"
	resumeOldETag  = "4d5e6f"
	resumeSentinel = "5e47e1"
)

// versionedSet is a flag set that knows the configuration it serves.
type versionedSet struct {
	service.FlagSet

	etag string
}

func (v versionedSet) ConfigETag() string { return v.etag }

func (versionedSet) ConfigModified() time.Time { return time.Unix(1_700_000_000, 0) }

// resumeManager resolves every key to the flag set resumeSet.
type resumeManager struct {
	set    service.FlagSet
	setErr error
}

func (*resumeManager) FlagSetName(string) (string, error) { return resumeSet, nil }

func (*resumeManager) IsDefaultFlagSet() bool { return false }

//nolint:ireturn // the seam of the HTTP layer
func (m *resumeManager) FlagSet(string) (service.FlagSet, error) { return m.set, m.setErr }

func TestSSEFlagChange_Resume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		manager *resumeManager
		query   string
		lastID  string
		wantIDs []string
	}{
		{
			name: "keyed, behind", manager: &resumeManager{set: versionedSet{etag: resumeETag}},
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: []string{resumeETag},
		},
		{
			name: "keyed, up to date", manager: &resumeManager{set: versionedSet{etag: resumeETag}},
			query: resumeKeyQuery, lastID: resumeETag, wantIDs: nil,
		},
		{
			name: "public, behind", manager: &resumeManager{set: versionedSet{etag: resumeETag}},
			query: "", lastID: resumeOldETag, wantIDs: []string{resumeETag},
		},
		{
			name: "public, up to date", manager: &resumeManager{set: versionedSet{etag: resumeETag}},
			query: "", lastID: resumeETag, wantIDs: nil,
		},
		{
			name: "no header", manager: &resumeManager{set: versionedSet{etag: resumeETag}},
			query: resumeKeyQuery, lastID: "", wantIDs: nil,
		},
		{
			name: "flag set not found", manager: &resumeManager{setErr: assert.AnError},
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: nil,
		},
		{
			name: "flag set without versions", manager: &resumeManager{set: versionedSet{}.FlagSet},
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sseService := stream.NewSSEService()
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

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)

			t.Cleanup(func() { _ = resp.Body.Close() })
			require.Equal(t, http.StatusOK, resp.StatusCode)

			scanner := bufio.NewScanner(resp.Body)
			require.True(t, scanner.Scan())
			require.Equal(t, ": connected", scanner.Text())

			// the sentinel ends the list: the catch-up, when there is one, was written before it
			require.NoError(t, sseService.BroadcastConfigChange(resumeSet, stream.ConfigIdentity{ETag: resumeSentinel}))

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
		})
	}
}
