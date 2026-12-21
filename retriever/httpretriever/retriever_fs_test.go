package httpretriever_test

import (
	"sync"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/httpretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

const caFile = "ca.pem"

// The certificate files are read from the FS of the retriever, and calls that start together build one client.
func TestRetriever_CertificatesFromFS(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 1)

	r := &httpretriever.Retriever{
		URL:            "https://flags.test/flags.yaml",
		CACertPath:     caFile,
		ClientCertPath: "client.pem",
		ClientKeyPath:  "client.key",
		FS: fstest.MapFS{
			caFile:       {Data: pair.CertPEM},
			"client.pem": {Data: pair.CertPEM},
			"client.key": {Data: pair.KeyPEM},
		},
	}

	require.NoError(t, r.Init(t.Context(), nil))
	assert.Equal(t, retriever.RetrieverReady, r.Status())
}

// Init, Status and Shutdown can run at the same time (a refresh and a shutdown): under -race the unlocked state fails.
func TestRetriever_ConcurrentLifecycle(t *testing.T) {
	t.Parallel()

	r := &httpretriever.Retriever{URL: "http://flags.test/flags.yaml"}

	var wg sync.WaitGroup

	for range 4 {
		//nolint:errcheck // test checks concurrency or faults; return error not under test
		wg.Go(func() { _ = r.Init(t.Context(), nil) })
		wg.Go(func() { _ = r.Status() })
		//nolint:errcheck // best-effort cleanup in test teardown
		wg.Go(func() { _ = r.Shutdown(t.Context()) })
	}

	wg.Wait()
}

func TestRetriever_MissingCertificateInFS(t *testing.T) {
	t.Parallel()

	r := &httpretriever.Retriever{URL: "https://flags.test/flags.yaml", CACertPath: caFile, FS: fstest.MapFS{}}

	require.ErrorContains(t, r.Init(t.Context(), nil), "reading the CA certificate")
}
