package azblobstorageretriever_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/azblobstorageretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

const (
	blobName = "flags.yaml"
	account  = "acc"
)

const fakeFlags = "flag-1:\n  variations:\n    a: true\n    b: false\n  defaultRule:\n    variation: a\n"

// newFake serves the flags blob and returns the service address.
func newFake(t *testing.T) string {
	t.Helper()

	fake := cloudfake.NewAzure("")
	require.NoError(t, fake.Put(blobName, []byte(fakeFlags)))

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	return fake.Endpoint(srv.URL)
}

func TestRetriever_Retrieve(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		object     string
		container  string
		wantBody   string
		wantErr    string
		wantStatus retriever.Status
		skipInit   bool
	}{
		{
			name: "the blob is returned as stored", object: blobName, container: cloudfake.AzureContainer,
			wantBody: fakeFlags, wantStatus: retriever.RetrieverReady,
		},
		{
			name: "a missing blob is an error naming it", object: "missing.yaml", container: cloudfake.AzureContainer,
			wantErr: "download Azure blob missing.yaml", wantStatus: retriever.RetrieverReady,
		},
		{
			name: "an unknown container is an error", object: blobName, container: "nope",
			wantErr: "download Azure blob flags.yaml", wantStatus: retriever.RetrieverReady,
		},
		{
			name:   "reserved container $root passes validation and reaches download",
			object: blobName, container: "$root",
			wantErr: "download Azure blob flags.yaml", wantStatus: retriever.RetrieverReady,
		},
		{
			name: "no container is refused", object: blobName,
			wantErr: "missing mandatory information object", wantStatus: retriever.RetrieverReady,
		},
		{
			name: "no object is refused", container: cloudfake.AzureContainer,
			wantErr: "missing mandatory information object", wantStatus: retriever.RetrieverReady,
		},
		{
			name: "a retriever that was never initialised is in error", object: blobName,
			container: cloudfake.AzureContainer, skipInit: true,
			wantErr: "client is not initialized", wantStatus: retriever.RetrieverError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			serviceURL := newFake(t)

			r := azblobstorageretriever.Retriever{
				Container: tt.container, Object: tt.object, AccountName: cloudfake.AzureAccount,
				AccountKey: cloudfake.AzureKey(), ServiceURL: serviceURL,
			}

			if !tt.skipInit {
				require.NoError(t, r.Init(context.Background(), nil))
			}

			got, err := r.Retrieve(context.Background())

			assert.Equal(t, tt.wantBody, string(got))
			assert.Equal(t, tt.wantStatus, r.Status())

			if tt.wantErr == "" {
				assert.NoError(t, err)

				return
			}

			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestRetriever_Init(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		retriever  *azblobstorageretriever.Retriever
		wantErr    string
		wantStatus retriever.Status
	}{
		{
			name:       "a shared key gives a ready retriever",
			retriever:  &azblobstorageretriever.Retriever{AccountName: account, AccountKey: cloudfake.AzureKey()},
			wantStatus: retriever.RetrieverReady,
		},
		{
			name:       "no key uses the default credential chain",
			retriever:  &azblobstorageretriever.Retriever{AccountName: account},
			wantStatus: retriever.RetrieverReady,
		},
		{
			name:       "no account name is refused",
			retriever:  &azblobstorageretriever.Retriever{AccountKey: cloudfake.AzureKey()},
			wantErr:    "\"AccountName\" cannot be empty",
			wantStatus: "",
		},
		{
			name:       "invalid account name is refused",
			retriever:  &azblobstorageretriever.Retriever{AccountName: "acct.evil", AccountKey: cloudfake.AzureKey()},
			wantErr:    "invalid Azure Blob Storage AccountName",
			wantStatus: "",
		},
		{
			name:       "a key that is not base64 is refused",
			retriever:  &azblobstorageretriever.Retriever{AccountName: account, AccountKey: "%%%"},
			wantErr:    "create Azure shared key credential",
			wantStatus: retriever.RetrieverError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.retriever.Init(context.Background(), nil)

			assert.Equal(t, tt.wantStatus, tt.retriever.Status())

			if tt.wantErr == "" {
				assert.NoError(t, err)

				return
			}

			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// A body that ends before its announced length is an error that names the blob and the container.
func TestRetriever_Retrieve_CutBody(t *testing.T) {
	t.Parallel()

	var served atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if served.Add(1) > 1 {
			// the new request of the retry of the read is refused for good
			http.Error(w, "gone", http.StatusForbidden)

			return
		}

		w.Header().Set("Content-Length", "100")
		w.Header().Set("ETag", `"0x1"`)
		w.WriteHeader(http.StatusOK)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("cut"))
	}))
	t.Cleanup(srv.Close)

	r := azblobstorageretriever.Retriever{
		AccountName: account, AccountKey: cloudfake.AzureKey(), ServiceURL: srv.URL,
		Container: cloudfake.AzureContainer, Object: blobName,
	}
	require.NoError(t, r.Init(context.Background(), nil))

	_, err := r.Retrieve(context.Background())
	require.ErrorContains(t, err, "unable to read from Azure Blob Storage Object flags.yaml in Container")
}

func TestRetriever_Shutdown(t *testing.T) {
	t.Parallel()

	serviceURL := newFake(t)
	r := azblobstorageretriever.Retriever{
		Container: cloudfake.AzureContainer, Object: blobName, AccountName: cloudfake.AzureAccount,
		AccountKey: cloudfake.AzureKey(), ServiceURL: serviceURL,
	}

	require.NoError(t, r.Init(context.Background(), nil))
	require.NoError(t, r.Shutdown(context.Background()))

	_, err := r.Retrieve(context.Background())

	assert.Equal(t, retriever.RetrieverError, r.Status(), "a retriever that was shut down cannot retrieve")
	assert.ErrorContains(t, err, "client is not initialized")
}

// A Shutdown beside a Retrieve and a Status neither races with them nor leaves the Retrieve with a nil client: it
// gets the blob or the error of a retriever that is not initialised.
func TestRetriever_ShutdownBesideRetrieve(t *testing.T) {
	t.Parallel()

	serviceURL := newFake(t)
	r := azblobstorageretriever.Retriever{
		Container: cloudfake.AzureContainer, Object: blobName, AccountName: cloudfake.AzureAccount,
		AccountKey: cloudfake.AzureKey(), ServiceURL: serviceURL,
	}

	require.NoError(t, r.Init(context.Background(), nil))

	var wg sync.WaitGroup

	wg.Go(func() {
		body, err := r.Retrieve(context.Background())
		if err != nil {
			assert.ErrorContains(t, err, "client is not initialized")

			return
		}

		assert.Equal(t, fakeFlags, string(body))
	})

	wg.Go(func() { assert.NoError(t, r.Shutdown(context.Background())) })

	wg.Go(func() { _ = r.Status() })

	wg.Wait()
}
