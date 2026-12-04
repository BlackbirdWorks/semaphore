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

// bbKeyOfRequest maps a request of the source API to the key: the branch is the first segment after src, the segments
// of the path are unescaped one by one.
func bbKeyOfRequest(r *http.Request) (string, bool) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), bbSrcPath+"main/")
	if !found {
		return "", false
	}

	parts := strings.Split(rest, "/")
	for i, part := range parts {
		plain, err := url.PathUnescape(part)
		if err != nil {
			return "", false
		}

		parts[i] = plain
	}

	return strings.Join(parts, "/"), r.URL.RawQuery == ""
}

func TestConformance_BitbucketStore(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "bitbucket", ghWaivers(), func(t *testing.T) storetest.Fixture {
		t.Helper()

		fake := newBackend(bbKeyOfRequest)
		srv := httptest.NewServer(fake)

		store, err := newBitbucketStore(&httpstore.BitbucketConfig{RepositorySlug: bbSlug, Endpoint: srv.URL})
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
