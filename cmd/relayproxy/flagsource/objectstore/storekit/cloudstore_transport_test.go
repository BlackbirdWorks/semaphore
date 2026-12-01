package storekit_test

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// closeFailureBound is how long a failing run waits for a connection that Close left open; a passing run does not wait.
const closeFailureBound = 30 * time.Second

type cloudBuild = func(t *testing.T, handler http.Handler) objectstore.ObjectStore

func cloudBuilds() map[string]cloudBuild {
	return map[string]cloudBuild{nameGCS: gcsStoreOnPrefix(""), nameAzure: azStoreOnPrefix("")}
}

// siblingHost is the address of a server under another host name than 127.0.0.1: the redirect policy compares hosts.
func siblingHost(t *testing.T, hits *atomic.Int32) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set(hdrGeneration, "9")
		w.Header().Set("ETag", tagOne)
		_, _ = w.Write([]byte("elsewhere"))
	}))
	t.Cleanup(srv.Close)

	return strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
}

// TestCloudStore_RedirectToAnotherHostIsRefused: a library adds its credential to every request it sends, a redirect
// included, so the store never follows one to another host.
func TestCloudStore_RedirectToAnotherHostIsRefused(t *testing.T) {
	t.Parallel()

	for name, build := range cloudBuilds() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var hits atomic.Int32

			other := siblingHost(t, &hits)
			store := build(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
			}))

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

			assertGet(t, &wantGet{reason: objectstore.ReasonDenied}, obj, err)
			assert.Zero(t, hits.Load(), "the other host saw a request")
			assert.NotContains(t, err.Error(), "127.0.0.1")
		})
	}
}

// TestGCSStore_RedirectDoesNotCarryTheToken: the token of a service account does not reach another host.
func TestGCSStore_RedirectDoesNotCarryTheToken(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	other := siblingHost(t, &hits)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/token") {
			_, _ = w.Write([]byte(`{"access_token":"the-token","token_type":"Bearer","expires_in":3600}`))

			return
		}

		http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
	assert.Zero(t, hits.Load(), "the other host saw a request")
}

// TestCloudStore_OneRequestPerGet: the libraries do not retry a throttled or failed answer, and do not resume a body
// that broke with a second request: the reader owns the retries and its budget.
func TestCloudStore_OneRequestPerGet(t *testing.T) {
	t.Parallel()

	reset := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(hdrGeneration, "4")
		w.Header().Set("ETag", tagOne)
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("12345"))

		ctl := http.NewResponseController(w)
		_ = ctl.Flush()

		conn, _, err := ctl.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})

	// the headers promise a body, and the connection ends before its first byte: the Google library reopens the read
	// at offset zero, which carries no Range header, so only a count of the requests of the call stops it
	resetBeforeTheBody := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(hdrGeneration, "4")
		w.Header().Set("ETag", tagOne)
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusOK)

		ctl := http.NewResponseController(w)
		_ = ctl.Flush()

		conn, _, err := ctl.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})

	unavailable := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	for name, build := range cloudBuilds() {
		for what, handler := range map[string]http.Handler{
			"503": unavailable, "reset in the body": reset, "reset before the body": resetBeforeTheBody,
		} {
			t.Run(name+"/"+what, func(t *testing.T) {
				t.Parallel()

				var hits atomic.Int32

				store := build(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					assert.Empty(t, r.Header.Get("Range"))
					handler.ServeHTTP(w, r)
				}))

				_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

				fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%v", err)
				assert.True(t, fetchErr.Retryable)
				assert.EqualValues(t, 1, hits.Load())
				assert.NotContains(t, err.Error(), "127.0.0.1", "the cause names no address")
			})
		}
	}
}

// TestCloudStore_ObjectNamesRoundTrip: names with characters that need escaping in a path reach the object they name.
func TestCloudStore_ObjectNamesRoundTrip(t *testing.T) {
	t.Parallel()

	keys := []string{
		"a b/c.yaml",
		"p%25/x",
		"h#a/sh?q=1/z",
		"ü/é.yaml",
		"a+b/c",
		"x%2Fy",
		"a;b/c",
		keyBackslash,
		"[x]/*",
		"tab\tname",
	}

	fixtures := map[string]func(*testing.T) storetest.Fixture{nameGCS: gcsFixtureOf(""), nameAzure: azFixtureOf("")}

	for name, fixture := range fixtures {
		for _, key := range keys {
			t.Run(name+"/"+key, func(t *testing.T) {
				t.Parallel()

				fixt := fixture(t)

				if !storekit.ValidCloudKey(key) {
					_, err := fixt.Store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 10})
					require.ErrorIs(t, err, storekit.ErrCloudKeyRefused)

					return
				}

				require.NoError(t, fixt.Backend.Put(key, []byte(bodyABC)))

				obj, err := fixt.Store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 10})
				require.NoError(t, err)
				assert.Equal(t, bodyABC, string(obj.Bytes))
			})
		}
	}
}

// TestCloudStore_KeyRules: the keys the services refuse are refused before the request.
func TestCloudStore_KeyRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		key    string
		valid  bool
	}{
		{name: "plain", key: "a/b.yaml", valid: true},
		{name: "a line feed", key: "a\nb", valid: false},
		{name: "a carriage return", key: "a\rb", valid: false},
		{name: "a delete character", key: "a\x7fb", valid: false},
		{name: "a trailing dot", key: "a/b.", valid: false},
		{name: "too many segments", key: strings.Repeat("a/", 254) + "b", valid: false},
		{name: "254 segments", key: strings.Repeat("a/", 253) + "b", valid: true},
		{name: "255 segments with the prefix", prefix: strings.Repeat("p/", 253) + "p", key: keyYAML, valid: false},
		{name: "254 segments with the prefix", prefix: strings.Repeat("p/", 252) + "p", key: keyYAML, valid: true},
		{name: "254 segments with a prefix slash", prefix: strings.Repeat("p/", 253), key: keyYAML, valid: true},
		{name: "255 segments with a prefix slash", prefix: strings.Repeat("p/", 254), key: keyYAML, valid: false},
		{
			name:   "the name fits only without the prefix",
			prefix: strings.Repeat("p", 1000),
			key:    strings.Repeat("k", 30),
		},
		{
			name:   "the name fits with the prefix",
			prefix: strings.Repeat("p", 1000),
			key:    strings.Repeat("k", 23),
			valid:  true,
		},
		{name: "not UTF-8", key: "a\xffb", valid: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.valid, storekit.ValidCloudName(tt.prefix, tt.key))

			for name, build := range map[string]func(string) cloudBuild{nameGCS: gcsStoreOnPrefix, nameAzure: azStoreOnPrefix} {
				var hits atomic.Int32

				store := build(tt.prefix)(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					hits.Add(1)
					w.WriteHeader(http.StatusNotFound)
				}))

				_, err := store.Get(t.Context(), objectstore.GetRequest{Key: tt.key, Limit: 10})

				if !tt.valid {
					require.ErrorIs(t, err, storekit.ErrCloudKeyRefused, name)
					assert.Zero(t, hits.Load(), name)
				}
			}
		})
	}
}

// TestGCSStore_GzipObject: an object stored compressed is decoded on the way, the size limit counts the decoded bytes
// and a bomb is cut at the limit.
func TestGCSStore_GzipObject(t *testing.T) {
	t.Parallel()

	compress := func(content string) []byte {
		var buf bytes.Buffer

		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write([]byte(content))
		require.NoError(t, zw.Close())

		return buf.Bytes()
	}

	serve := func(content []byte) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(hdrGeneration, "4")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			_, _ = w.Write(content)
		})
	}

	plain := strings.Repeat("manifest ", 100)

	t.Run("plain bytes", func(t *testing.T) {
		t.Parallel()

		obj, err := gcsStoreOn(
			t,
			serve(compress(plain)),
		).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10000})

		require.NoError(t, err)
		assert.Equal(t, plain, string(obj.Bytes))
	})

	t.Run("a bomb is too large", func(t *testing.T) {
		t.Parallel()

		bomb := compress(strings.Repeat("0", 10<<20))
		require.Less(t, len(bomb), 64<<10, "the stored object is small")

		_, err := gcsStoreOn(t, serve(bomb)).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 1 << 20})

		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})
}

// TestAzureBlobStore_ParallelGets: the answer a call reads is the answer of its own request.
func TestAzureBlobStore_ParallelGets(t *testing.T) {
	t.Parallel()

	store := azStoreOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "busy") {
			w.Header().Set("X-Ms-Error-Code", "ServerBusy")
			w.Header().Set(hdrRetryAfter, "7")
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		w.Header().Set("ETag", tagOne)
		_, _ = w.Write([]byte("ok"))
	}))

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		fail []string
	)

	for i := range 64 {
		wg.Go(func() {
			key := "good"
			if i%2 == 0 {
				key = "busy"
			}

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 10})
			fetchErr, isFetch := errors.AsType[*objectstore.FetchError](err)

			good := key == "good" && err == nil && string(obj.Bytes) == "ok"
			busy := key == "busy" && isFetch && fetchErr.Throttled && fetchErr.RetryAfter == 7*time.Second

			if !good && !busy {
				mu.Lock()

				fail = append(fail, fmt.Sprintf("%s: %v", key, err))
				mu.Unlock()
			}
		})
	}

	wg.Wait()

	assert.Empty(t, fail)
}

// TestCloudStore_BucketCreatedLater: a bucket or container that does not exist is a denied read, and the same store
// reads once it exists.
func TestCloudStore_BucketCreatedLater(t *testing.T) {
	t.Parallel()

	for name, backend := range map[string]interface {
		http.Handler
		storetest.Backend
	}{nameGCS: cloudfake.NewGCS(""), nameAzure: cloudfake.NewAzure("")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var created atomic.Bool

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !created.Load() {
					r.URL.Path = "/nowhere" + r.URL.Path
					r.URL.RawPath = ""
				}

				backend.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)

			var store objectstore.ObjectStore

			if name == nameGCS {
				gcs, err := gcsstore.New(t.Context(), &gcsstore.Config{
					Bucket: cloudfake.GCSBucket, Endpoint: srv.URL + "/storage/v1/",
				})
				require.NoError(t, err)
				t.Cleanup(func() { _ = gcs.Close() })

				store = gcs
			} else {
				blobs, err := azurestore.New(&azurestore.Config{
					AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
					AccountKey: storekit.NewSecret(azKey()),
				})
				require.NoError(t, err)
				t.Cleanup(blobs.CloseIdleConnections)

				store = blobs
			}

			require.NoError(t, backend.Put(keyYAML, []byte(bodyABC)))

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
			require.ErrorIs(t, err, storekit.ErrCloudNoContainer)

			created.Store(true)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
			require.NoError(t, err)
			assert.Equal(t, bodyABC, string(obj.Bytes))
		})
	}
}

// TestGCSStore_CloseClosesTheConnections: no connection stays open after Close.
func TestGCSStore_CloseClosesTheConnections(t *testing.T) {
	t.Parallel()

	closed := make(chan struct{}, 8)

	srv := httptest.NewUnstartedServer(
		answer{status: http.StatusOK, headers: map[string]string{hdrGeneration: "3"}, body: "x"},
	)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
	})
	require.NoError(t, err)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	require.NoError(t, store.Close())

	select {
	case <-closed:
	// the timer is only the bound of a failure: t.Context() is cancelled after the test body returns, so a Close that
	// leaves the connection open would otherwise block here until the package timeout. A passing run never waits on it.
	case <-time.After(closeFailureBound):
		require.FailNow(t, "the connection stayed open")
	}
}

// TestNewGCSStore_OnlyAServiceAccountKey: a key file of another kind (a workload identity configuration reads a URL or
// a file of its own) is refused, and the refusal does not quote it.
func TestNewGCSStore_OnlyAServiceAccountKey(t *testing.T) {
	t.Parallel()

	kinds := map[string]string{
		"authorized user": `{"type":"authorized_user","client_id":"CANARY","client_secret":"CANARY",` +
			`"refresh_token":"CANARY"}`,
		"external account": `{"type":"external_account","audience":"CANARY","subject_token_type":"x",` +
			`"token_url":"http://127.0.0.1:1/t","credential_source":{"file":"/etc/passwd"}}`,
	}

	for name, doc := range kinds {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: "b", Endpoint: loopback, CredentialsJSON: storekit.NewSecret(doc),
			})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.NotContains(t, err.Error(), "CANARY")
		})
	}
}

// TestCloudStore_ErrorBodyIsCapped: the libraries read the body of a failed answer whole before the reader sees it, so
// the transport cuts it: a hostile endpoint cannot make one failed request buffer what it sends.
func TestCloudStore_ErrorBodyIsCapped(t *testing.T) {
	t.Parallel()

	const (
		offered = 128 << 20
		chunk   = 64 << 10
		// a cap far below what was offered; what fits in the socket buffers of both ends is a few megabytes
		wantAtMost = 32 << 20
	)

	for name, build := range cloudBuilds() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var written atomic.Int64

			store := build(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)

				block := bytes.Repeat([]byte("x"), chunk)

				for written.Load() < offered {
					n, err := w.Write(block)
					written.Add(int64(n))

					if err != nil {
						return
					}
				}
			}))

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

			fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok, "%v", err)
			assert.True(t, fetchErr.Retryable)
			assert.Less(t, written.Load(), int64(wantAtMost))
		})
	}
}
