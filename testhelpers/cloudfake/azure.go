package cloudfake

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

const (
	// AzureAccount and AzureContainer are the account and the container the fake serves.
	AzureAccount = "devaccount"
	// AzureContainer is the container the fake serves.
	AzureContainer = "control"

	azBlobPath = "/" + AzureAccount + "/" + AzureContainer + "/"
	azKeyText  = "not-a-real-key"
	azCode     = "X-Ms-Error-Code"
)

// Azure is the fake of the Blob service: Get Blob with If-None-Match and versionid, Get Blob Properties and List
// Blobs. It is a [storetest.Backend] and an [http.Handler].
type Azure struct {
	*objects

	dirs  map[string]bool
	dirMu sync.Mutex
}

// NewAzure returns a fake whose blobs live below the prefix (empty: none).
func NewAzure(prefix string) *Azure {
	return &Azure{objects: newObjects(prefix, azVersionID), dirs: map[string]bool{}}
}

// Endpoint is the service address of the fake served at base.
func (*Azure) Endpoint(base string) string { return base + "/" + AzureAccount }

// AzureKey is a base64 string, which is all the signature needs: the fake does not check it.
func AzureKey() string { return base64.StdEncoding.EncodeToString([]byte(azKeyText)) }

// azTag is the ETag of a blob as the response header writes it, with quotes. The list XML of the real service writes it
// with no quotes, so the list of the fake trims them.
func azTag(id int64) string { return `"0x` + strconv.FormatInt(id, 16) + `"` }

func azVersionID(id int64) string { return "v" + strconv.FormatInt(id, 10) }

// azError writes the error answer of the service: the code is in a header and in the body.
func azError(w http.ResponseWriter, status int, code string, header map[string]string) {
	for name, value := range header {
		w.Header().Set(name, value)
	}

	w.Header().Set(azCode, code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)

	_, err := w.Write([]byte("<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>" + code + "</Code></Error>"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}
}

// azFault answers the fault of the blob and tells whether it did.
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

// azVersion reads the versionid parameter: zero for none, false for a value that is no version id.
func azVersion(r *http.Request) (int64, bool) {
	version := r.URL.Query().Get("versionid")
	if version == "" {
		return 0, true
	}

	id, err := strconv.ParseInt(strings.TrimPrefix(version, "v"), 10, 64)

	return id, err == nil && strings.HasPrefix(version, "v")
}

// ServeHTTP implements [http.Handler].
func (a *Azure) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.EscapedPath() == strings.TrimSuffix(azBlobPath, "/") && r.URL.Query().Get("comp") == "list" {
		a.serveList(w, r)

		return
	}

	rest, found := strings.CutPrefix(r.URL.EscapedPath(), azBlobPath)
	name, err := url.PathUnescape(rest)
	want, validVersion := azVersion(r)

	switch {
	case a.down.Load():
		azError(w, http.StatusServiceUnavailable, "ServerUnavailable", nil)

		return
	case !found:
		azError(w, http.StatusNotFound, "ContainerNotFound", nil)

		return
	case err != nil || (r.Method != http.MethodGet && r.Method != http.MethodHead):
		azError(w, http.StatusBadRequest, "InvalidUri", nil)

		return
	case azFault(w, a.faultOf(name)), a.stalled(r, name):
		return
	case !validVersion:
		azError(w, http.StatusBadRequest, "InvalidQueryParameterValue", nil)

		return
	}

	blob, ok := a.lookup(name, want)
	if !ok {
		azError(w, http.StatusNotFound, "BlobNotFound", nil)

		return
	}

	w.Header().Set("ETag", azTag(blob.id))
	w.Header().Set("X-Ms-Version-Id", azVersionID(blob.id))
	w.Header().Set("X-Ms-Blob-Type", "BlockBlob")

	if r.Header.Get("If-None-Match") == azTag(blob.id) {
		w.Header().Set(azCode, "ConditionNotMet")
		w.WriteHeader(http.StatusNotModified)

		return
	}

	w.Header().Set("Last-Modified", azModified)

	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.Itoa(len(blob.content)))
		w.WriteHeader(http.StatusOK)

		return
	}

	serveBody(w, r, blob.content, a.hangOf(name))
}
