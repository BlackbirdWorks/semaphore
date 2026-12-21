package cloudfake_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

func azureFixture(prefix string) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := cloudfake.NewAzure(prefix)
		srv := httptest.NewServer(backend)

		store, err := azurestore.New(&azurestore.Config{
			AccountName: cloudfake.AzureAccount, Container: cloudfake.AzureContainer, Prefix: prefix,
			Endpoint: backend.Endpoint(srv.URL), AccountKey: storekit.NewSecret(cloudfake.AzureKey()),
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: storetest.CloudWaivers()}
	}
}

func gcsFixture(prefix string) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := cloudfake.NewGCS(prefix)
		srv := httptest.NewServer(backend)

		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: cloudfake.GCSBucket, Prefix: prefix, Endpoint: backend.Endpoint(srv.URL),
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			require.NoError(t, store.Close(context.Background()))
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: storetest.CloudWaivers()}
	}
}

// The fakes are what the conformance suites of the cloud stores run on, so the suites run on them here too: every case
// of the contract that the fake is meant to arrange (faults, hangs, versions, listings) is exercised by its own tests.
func TestFakes_Conformance(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fixture func(*testing.T) storetest.Fixture
		name    string
	}{
		{name: "azure", fixture: azureFixture("")},
		{name: "azure with a prefix", fixture: azureFixture("tenant/a")},
		{name: "gcs", fixture: gcsFixture("")},
		{name: "gcs with a prefix", fixture: gcsFixture("tenant/a")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, tt.name, storetest.CloudWaivers(), tt.fixture)

			assert.Equal(t, map[string]string{
				storetest.CaseContentAddressedETag: "content-addressed-etag: " + storetest.ReasonCloudETag,
			}, report.Unsupported)
			assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
		})
	}
}

// The fake of the Blob service lists, and answers a listing with the lister contract.
func TestAzure_Lister(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "tenant/a"} {
		storetest.RunLister(t, "azure "+prefix, func(t *testing.T) storetest.ListerFixture {
			t.Helper()

			fix := azureFixture(prefix)(t)

			lister, ok := fix.Store.(*azurestore.Store)
			require.True(t, ok)

			return storetest.ListerFixture{Store: fix.Store, Lister: lister, Backend: fix.Backend}
		})
	}
}

func listBody(t *testing.T, srv *httptest.Server, query string) (int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(
		t.Context(),
		http.MethodGet,
		srv.URL+"/"+cloudfake.AzureAccount+"/"+cloudfake.AzureContainer+"?restype=container&comp=list&"+query,
		http.NoBody,
	)
	require.NoError(t, err)

	resp, err := srv.Client().Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(body)
}

// A listing shows the metadata of a directory entry only when it asks for it, a blob written outside the prefix is in
// the container, and a fake that went down answers 503.
func TestAzure_ListMetadataAndOutage(t *testing.T) {
	t.Parallel()

	backend := cloudfake.NewAzure("p")
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	backend.PutDirectory("p/dir")
	backend.PutOutside("other/a.yaml", []byte("a"))

	status, plain := listBody(t, srv, "")
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, plain, "<Name>p/dir</Name>")
	assert.Contains(t, plain, "<Name>other/a.yaml</Name>")
	assert.NotContains(t, plain, "hdi_isfolder")

	_, withMeta := listBody(t, srv, "include=metadata")
	assert.Contains(t, withMeta, "<hdi_isfolder>true</hdi_isfolder>")
	assert.Equal(t, 1, strings.Count(withMeta, "hdi_isfolder>true"), "only the directory entry has it")

	backend.GoDown()

	status, _ = listBody(t, srv, "")
	assert.Equal(t, http.StatusServiceUnavailable, status)
}
