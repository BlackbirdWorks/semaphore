package manifestreader_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
)

const (
	gcsBucket      = "control"
	gcsAPIPath     = "/storage/v1/b/" + gcsBucket + "/o/"
	gcsMissingBody = "The specified bucket does not exist."
)

// gcsBackend speaks the one request of the JSON API the store makes: the media download of an object, with the
// generation and ifGenerationNotMatch parameters.
type gcsBackend struct {
	*cloudObjects
	prefix string
}

var _ storetest.Backend = (*gcsBackend)(nil)

func (b *gcsBackend) Put(key string, content []byte) error {
	b.put(b.prefix+key, content)

	return nil
}

func (b *gcsBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *gcsBackend) Delete(key string) error {
	b.remove(b.prefix + key)

	return nil
}

func (b *gcsBackend) Fail(key string, fault storetest.Fault) error {
	b.failWith(b.prefix+key, fault)

	return nil
}

func (b *gcsBackend) Hang(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, false), nil
}

func (b *gcsBackend) HangBody(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, true), nil
}

func (b *gcsBackend) PutVersion(key string, content []byte) (string, error) {
	return strconv.FormatInt(b.put(b.prefix+key, content), 10), nil
}

// gcsError writes the error document of the JSON API.
func gcsError(w http.ResponseWriter, status int, message string, header map[string]string) {
	for name, value := range header {
		w.Header().Set(name, value)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": status, "message": message}})
}

func (b *gcsBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), gcsAPIPath)
	if !found {
		gcsError(w, http.StatusNotFound, gcsMissingBody, nil)

		return
	}

	name, err := url.PathUnescape(rest)
	query := r.URL.Query()

	if err != nil || r.Method != http.MethodGet || query.Get("alt") != "media" {
		gcsError(w, http.StatusBadRequest, "bad request", nil)

		return
	}

	switch b.fault(name) {
	case storetest.FaultDenied:
		gcsError(w, http.StatusForbidden, "denied", nil)

		return
	case storetest.FaultTransient:
		gcsError(w, http.StatusServiceUnavailable, "unavailable", nil)

		return
	case storetest.FaultThrottled:
		gcsError(w, http.StatusTooManyRequests, "slow down", map[string]string{"Retry-After": "30"})

		return
	case storetest.FaultNone:
	}

	if hang := b.hangOf(name); hang.hang != nil && !hang.body && hang.hang.Block(r.Context()) != nil {
		return
	}

	want, _ := strconv.ParseInt(query.Get("generation"), 10, 64)

	object, ok := b.lookup(name, want)
	if !ok {
		gcsError(w, http.StatusNotFound, "No such object: "+gcsBucket+"/"+name, nil)

		return
	}

	w.Header().Set("X-Goog-Generation", strconv.FormatInt(object.id, 10))

	if not, _ := strconv.ParseInt(query.Get("ifGenerationNotMatch"), 10, 64); not == object.id {
		w.WriteHeader(http.StatusNotModified)

		return
	}

	serveCloudBody(w, r, object.content, b.hangOf(name))
}

// gcsFixtureOf serves a store with the prefix (empty: none).
func gcsFixtureOf(prefix string) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := &gcsBackend{cloudObjects: newCloudObjects()}
		if prefix != "" {
			backend.prefix = prefix + "/"
		}

		srv := httptest.NewServer(backend)

		store, err := manifestreader.NewGCSStore(context.Background(), &manifestreader.GCSStoreConfig{
			Bucket: gcsBucket, Prefix: prefix, Endpoint: srv.URL + "/storage/v1/",
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			require.NoError(t, store.Close())
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: cloudWaivers()}
	}
}
