package manifestreader_test

import (
	"encoding/base64"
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
	azAccount   = "devaccount"
	azContainer = "control"
	azBlobPath  = "/" + azAccount + "/" + azContainer + "/"
	// azKey is a base64 string, which is all the signature needs: the fake does not check it.
	azKeyText = "not-a-real-key"
)

// azStatusNone is the status that has no error code of its own in the fake.
const azCodeBlobNotFound = "BlobNotFound"

// azBackend speaks the one request of the Blob service the store makes: Get Blob, with If-None-Match and versionid.
type azBackend struct {
	*cloudObjects
	prefix string
}

var _ storetest.Backend = (*azBackend)(nil)

func azKey() string { return base64.StdEncoding.EncodeToString([]byte(azKeyText)) }

func azTag(id int64) string { return `"0x` + strconv.FormatInt(id, 16) + `"` }

func azVersionID(id int64) string { return "v" + strconv.FormatInt(id, 10) }

func (b *azBackend) Put(key string, content []byte) error {
	b.put(b.prefix+key, content)

	return nil
}

func (b *azBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *azBackend) Delete(key string) error {
	b.remove(b.prefix + key)

	return nil
}

func (b *azBackend) Fail(key string, fault storetest.Fault) error {
	b.failWith(b.prefix+key, fault)

	return nil
}

func (b *azBackend) Hang(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, false), nil
}

func (b *azBackend) HangBody(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, true), nil
}

func (b *azBackend) PutVersion(key string, content []byte) (string, error) {
	return azVersionID(b.put(b.prefix+key, content)), nil
}

// azError writes the error answer of the service: the code is in a header and in the body.
func azError(w http.ResponseWriter, status int, code string, header map[string]string) {
	for name, value := range header {
		w.Header().Set(name, value)
	}

	w.Header().Set("x-ms-error-code", code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)

	_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>" + code + "</Code></Error>"))
}

// azFaultStatus answers the fault of a key and tells whether it did.
func azFault(w http.ResponseWriter, fault storetest.Fault) bool {
	switch fault {
	case storetest.FaultDenied:
		azError(w, http.StatusForbidden, "AuthorizationFailure", nil)
	case storetest.FaultTransient:
		azError(w, http.StatusInternalServerError, "InternalError", nil)
	case storetest.FaultThrottled:
		azError(w, http.StatusServiceUnavailable, "ServerBusy", map[string]string{"Retry-After": "30"})
	case storetest.FaultNone:
		return false
	}

	return true
}

func (b *azBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), azBlobPath)
	if !found {
		azError(w, http.StatusNotFound, "ContainerNotFound", nil)

		return
	}

	name, err := url.PathUnescape(rest)
	if err != nil || r.Method != http.MethodGet {
		azError(w, http.StatusBadRequest, "InvalidUri", nil)

		return
	}

	if azFault(w, b.fault(name)) {
		return
	}

	if hang := b.hangOf(name); hang.hang != nil && !hang.body && hang.hang.Block(r.Context()) != nil {
		return
	}

	var want int64

	if version := r.URL.Query().Get("versionid"); version != "" {
		id, parseErr := strconv.ParseInt(strings.TrimPrefix(version, "v"), 10, 64)
		if parseErr != nil || !strings.HasPrefix(version, "v") {
			azError(w, http.StatusBadRequest, "InvalidQueryParameterValue", nil)

			return
		}

		want = id
	}

	object, ok := b.lookup(name, want)
	if !ok {
		azError(w, http.StatusNotFound, azCodeBlobNotFound, nil)

		return
	}

	w.Header().Set("ETag", azTag(object.id))
	w.Header().Set("x-ms-version-id", azVersionID(object.id))
	w.Header().Set("x-ms-blob-type", "BlockBlob")

	if r.Header.Get("If-None-Match") == azTag(object.id) {
		w.Header().Set("x-ms-error-code", "ConditionNotMet")
		w.WriteHeader(http.StatusNotModified)

		return
	}

	serveCloudBody(w, r, object.content, b.hangOf(name))
}

// azFixtureOf serves a store with the prefix (empty: none).
func azFixtureOf(prefix string) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := &azBackend{cloudObjects: newCloudObjects()}
		if prefix != "" {
			backend.prefix = prefix + "/"
		}

		srv := httptest.NewServer(backend)

		store, err := manifestreader.NewAzureBlobStore(&manifestreader.AzureBlobStoreConfig{
			AccountName: azAccount, Container: azContainer, Prefix: prefix, Endpoint: srv.URL + "/" + azAccount,
			AccountKey: manifestreader.NewSecret(azKey()),
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			require.NoError(t, store.Close())
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: cloudWaivers()}
	}
}
