package githubretriever_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever/githubretriever"
)

// blockedMint holds the access_tokens request until released.
type blockedMint struct {
	entered chan struct{}
	release chan struct{}
	inner   appMockHTTP
}

// pkcs8PEM is the PKCS#8 encoding of a key made at run time: the repository holds no key.
func pkcs8PEM(t *testing.T) string {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func TestGitHubAppAuth_PKCS8AndFS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		configure func(r *githubretriever.Retriever, keyPEM string)
		name      string
	}{
		{name: "PKCS#8 key", configure: func(r *githubretriever.Retriever, keyPEM string) { r.PrivateKey = keyPEM }},
		{name: "PKCS#8 key file read through the FS", configure: func(r *githubretriever.Retriever, keyPEM string) {
			r.PrivateKeyFile = keyFileName
			r.FS = fstest.MapFS{keyFileName: {Data: []byte(keyPEM)}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mock := &appMockHTTP{}
			r := newAppRetriever("", mock)
			tt.configure(r, pkcs8PEM(t))

			require.NoError(t, r.Init(t.Context(), nil))

			got, err := r.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Equal(t, []byte(flagBody), got)
		})
	}
}

// Calls that start together mint one installation token, and the parsed key is read once.
func TestGitHubAppAuth_ConcurrentCallsMintOnce(t *testing.T) {
	t.Parallel()

	_, keyPEM := generateTestKey(t)
	mock := &appMockHTTP{}
	r := newAppRetriever(keyPEM, mock)

	var wg sync.WaitGroup

	errs := make(chan error, 8)

	for range 8 {
		wg.Go(func() {
			_, err := r.Retrieve(t.Context())
			errs <- err
		})
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()

	assert.Equal(t, 1, mock.tokenCalls, "the token is minted once")
}

func (b *blockedMint) Do(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/access_tokens") {
		b.entered <- struct{}{}

		select {
		case <-b.release:
		case <-req.Context().Done():
			return nil, fmt.Errorf("mint ended: %w", req.Context().Err())
		}
	}

	return b.inner.Do(req)
}

// While a call waits for the token endpoint, Shutdown, Status and a second call with its own context do not wait for
// the lock: the lock is not held across the request.
func TestGitHubAppAuth_LockNotHeldAcrossTheTokenRequest(t *testing.T) {
	t.Parallel()

	_, keyPEM := generateTestKey(t)
	mock := &blockedMint{entered: make(chan struct{}, 4), release: make(chan struct{})}
	r := newAppRetriever(keyPEM, &mock.inner)
	r.SetHTTPClient(mock)

	var wg sync.WaitGroup

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	wg.Go(func() { _, _ = r.Retrieve(t.Context()) })

	<-mock.entered

	// the second call has a context that ends: it returns with it though the first call still waits
	ctx, cancel := context.WithCancel(t.Context())
	second := make(chan error, 1)

	go func() {
		_, err := r.Retrieve(ctx)
		second <- err
	}()

	cancel()

	shutdown := make(chan error, 1)

	go func() { shutdown <- r.Shutdown(t.Context()) }()

	bound := time.After(30 * time.Second) // only the bound of a failing run

	for range 2 {
		select {
		case err := <-second:
			require.ErrorIs(t, err, context.Canceled)
		case err := <-shutdown:
			require.NoError(t, err)
		case <-bound:
			require.FailNow(t, "a call waited for the token request though its context ended or it only shuts down")
		}
	}

	_ = r.Status()

	close(mock.release)
	wg.Wait()
}
