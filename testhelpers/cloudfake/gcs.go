package cloudfake

import (
	"encoding/json/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// GCSBucket is the bucket the fake serves.
	GCSBucket = "control"

	gcsAPIPath = "/storage/v1/b/" + GCSBucket + "/o/"
	gcsHeader  = "X-Goog-Generation"
)

// GCS is the fake of the JSON API: one bucket, the media download of an object with the generation and
// ifGenerationNotMatch parameters. It is a [storetest.Backend] and an [http.Handler].
type GCS struct {
	*objects
}

// gcsErrorDoc is the error document of the JSON API.
type gcsErrorDoc struct {
	Error struct {
		Message string `json:"message"`
		Code    int    `json:"code"`
	} `json:"error"`
}

// NewGCS returns a fake whose objects live below the prefix (empty: none).
func NewGCS(prefix string) *GCS {
	return &GCS{objects: newObjects(prefix, func(id int64) string { return strconv.FormatInt(id, 10) })}
}

// Endpoint is the JSON API address of the fake served at base.
func (*GCS) Endpoint(base string) string { return base + "/storage/v1/" }

func gcsError(w http.ResponseWriter, status int, message string, header map[string]string) {
	for name, value := range header {
		w.Header().Set(name, value)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	var doc gcsErrorDoc

	doc.Error.Code, doc.Error.Message = status, message

	body, err := json.Marshal(doc, jsonkit.Wire())
	if err == nil {
		//nolint:errcheck // best-effort write in test fake server
		_, _ = w.Write(body)
	}
}

// fault answers the fault of the object and tells whether it did.
func gcsFault(w http.ResponseWriter, fault storetest.Fault) bool {
	switch fault {
	case storetest.FaultDenied:
		gcsError(w, http.StatusForbidden, "denied", nil)
	case storetest.FaultTransient:
		gcsError(w, http.StatusServiceUnavailable, "unavailable", nil)
	case storetest.FaultThrottled:
		gcsError(w, http.StatusTooManyRequests, "slow down", map[string]string{"Retry-After": "30"})
	case storetest.FaultNone:
		return false
	}

	return true
}

// ServeHTTP implements [http.Handler].
func (g *GCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), gcsAPIPath)
	name, err := url.PathUnescape(rest)
	query := r.URL.Query()

	switch {
	case g.down.Load():
		gcsError(w, http.StatusServiceUnavailable, "unavailable", nil)

		return
	case !found:
		gcsError(w, http.StatusNotFound, "The specified bucket does not exist.", nil)

		return
	case err != nil || r.Method != http.MethodGet || query.Get("alt") != "media":
		gcsError(w, http.StatusBadRequest, "bad request", nil)

		return
	case gcsFault(w, g.faultOf(name)), g.stalled(r, name):
		return
	}

	//nolint:errcheck // test fake parses/encodes controlled fixture input
	want, _ := strconv.ParseInt(query.Get("generation"), 10, 64)

	obj, ok := g.lookup(name, want)
	if !ok {
		gcsError(w, http.StatusNotFound, "No such object: "+GCSBucket+"/"+name, nil)

		return
	}

	w.Header().Set(gcsHeader, strconv.FormatInt(obj.id, 10))

	//nolint:errcheck // test fake parses/encodes controlled fixture input
	if held, _ := strconv.ParseInt(query.Get("ifGenerationNotMatch"), 10, 64); held == obj.id {
		w.WriteHeader(http.StatusNotModified)

		return
	}

	serveBody(w, r, obj.content, g.hangOf(name))
}
