package storekit_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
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
		//nolint:errcheck // best-effort write in test handler or fake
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

			storetest.AssertGet(t, &storetest.WantGet{Reason: objectstore.ReasonDenied}, &obj, err)
			assert.Zero(t, hits.Load(), "the other host saw a request")
			assert.NotContains(t, err.Error(), "127.0.0.1")
		})
	}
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
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("12345"))

		ctl := http.NewResponseController(w)
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = ctl.Flush()

		conn, _, err := ctl.Hijack()
		if err == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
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
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = ctl.Flush()

		conn, _, err := ctl.Hijack()
		if err == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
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
				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = gcs.Close(context.Background()) })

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
