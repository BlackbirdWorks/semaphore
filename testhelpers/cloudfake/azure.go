package cloudfake

import (
	"encoding/base64"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	// AzureAccount and AzureContainer are the account and the container the fake serves.
	AzureAccount   = "devaccount"
	AzureContainer = "control"

	azBlobPath = "/" + AzureAccount + "/" + AzureContainer + "/"
	azKeyText  = "not-a-real-key"
)

const azCodeBlobNotFound = "BlobNotFound"

// Azure speaks the one request of the Blob service the store makes: Get Blob, with If-None-Match and versionid.
// Azure is the fake of the Blob service: Get Blob with If-None-Match and versionid.
type Azure struct {
	*cloudObjects
	prefix string
}

// NewAzure returns a fake whose blobs live below the prefix (empty: none).
func NewAzure(prefix string) *Azure {
	out := &Azure{cloudObjects: newCloudObjects()}
	if prefix != "" {
		out.prefix = prefix + "/"
	}

	return out
}

// Endpoint is the service address of the fake served at base.
func (*Azure) Endpoint(base string) string { return base + "/" + AzureAccount }

var _ storetest.Backend = (*Azure)(nil)

// AzureKey is a base64 string, which is all the signature needs: the fake does not check it.
func AzureKey() string { return base64.StdEncoding.EncodeToString([]byte(azKeyText)) }

func azTag(id int64) string { return `"0x` + strconv.FormatInt(id, 16) + `"` }

func azVersionID(id int64) string { return "v" + strconv.FormatInt(id, 10) }

func (b *Azure) Put(key string, content []byte) error {
	b.put(b.prefix+key, content)

	return nil
}

func (b *Azure) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *Azure) Delete(key string) error {
	b.remove(b.prefix + key)

	return nil
}

func (b *Azure) Fail(key string, fault storetest.Fault) error {
	b.failWith(b.prefix+key, fault)

	return nil
}

func (b *Azure) Hang(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, false), nil
}

func (b *Azure) HangBody(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, true), nil
}

func (b *Azure) PutVersion(key string, content []byte) (string, error) {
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

// ServeHTTP implements http.Handler.
func (b *Azure) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if b.down.Load() {
		azError(w, http.StatusServiceUnavailable, "ServerUnavailable", nil)

		return
	}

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
