package cloudfake

import (
	"encoding/json"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	// GCSBucket is the bucket the fake serves.
	GCSBucket = "control"

	gcsAPIPath     = "/storage/v1/b/" + GCSBucket + "/o/"
	gcsMissingBody = "The specified bucket does not exist."
)

// GCS speaks the one request of the JSON API the store makes: the media download of an object, with the
// generation and ifGenerationNotMatch parameters.
// GCS is the fake of the JSON API: one bucket, the media download of an object with the generation and
// ifGenerationNotMatch parameters.
type GCS struct {
	*cloudObjects
	prefix string
}

// NewGCS returns a fake whose objects live below the prefix (empty: none).
func NewGCS(prefix string) *GCS {
	out := &GCS{cloudObjects: newCloudObjects()}
	if prefix != "" {
		out.prefix = prefix + "/"
	}

	return out
}

// Endpoint is the JSON API address of the fake served at base.
func (*GCS) Endpoint(base string) string { return base + "/storage/v1/" }

var _ storetest.Backend = (*GCS)(nil)

func (b *GCS) Put(key string, content []byte) error {
	b.put(b.prefix+key, content)

	return nil
}

func (b *GCS) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *GCS) Delete(key string) error {
	b.remove(b.prefix + key)

	return nil
}

func (b *GCS) Fail(key string, fault storetest.Fault) error {
	b.failWith(b.prefix+key, fault)

	return nil
}

func (b *GCS) Hang(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, false), nil
}

func (b *GCS) HangBody(key string) (*storetest.Hang, error) {
	return b.arrange(b.prefix+key, true), nil
}

func (b *GCS) PutVersion(key string, content []byte) (string, error) {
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

// ServeHTTP implements http.Handler.
func (b *GCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if b.down.Load() {
		gcsError(w, http.StatusServiceUnavailable, "unavailable", nil)

		return
	}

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
		gcsError(w, http.StatusNotFound, "No such object: "+GCSBucket+"/"+name, nil)

		return
	}

	w.Header().Set("X-Goog-Generation", strconv.FormatInt(object.id, 10))

	if not, _ := strconv.ParseInt(query.Get("ifGenerationNotMatch"), 10, 64); not == object.id {
		w.WriteHeader(http.StatusNotModified)

		return
	}

	serveCloudBody(w, r, object.content, b.hangOf(name))
}
