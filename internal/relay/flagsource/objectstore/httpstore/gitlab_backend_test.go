package httpstore_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

// glKeyOfRequest maps a request of the repository files API to the key: the file is the one segment before /raw.
func glKeyOfRequest(r *http.Request) (string, bool) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), glFilesPath)
	segment, raw := strings.CutSuffix(rest, "/raw")
	key, err := url.PathUnescape(segment)

	return key, found && raw && err == nil && !strings.Contains(segment, "/") && r.URL.RawQuery == "ref=main"
}

func TestConformance_GitLabStore(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "gitlab", ghWaivers(), func(t *testing.T) storetest.Fixture {
		t.Helper()

		fake := newBackend(glKeyOfRequest)
		srv := httptest.NewServer(fake)

		store, err := newGitLabStore(&httpstore.GitLabConfig{RepositorySlug: glSlug, Endpoint: srv.URL})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: fake, Unsupported: ghWaivers()}
	})

	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
}
