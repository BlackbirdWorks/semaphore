package httpstore_test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

const (
	ghContentsPath = "/repos/acme/flags/contents/"
	ghRawMedia     = "application/vnd.github.raw"
)

const reasonGitHubNoVersions = "a file read through the contents API is the file of the branch: no version ids"

var _ storetest.Backend = (*ghBackend)(nil)

type ghHang struct {
	hang *storetest.Hang
	body bool
}

// backend is the contents API of the tests for the shared suite: objects in memory with the ETag of their digest,
// faults and hangs per key. It serves only a request that asks for the branch and the raw media type, and exactly the
// path the store builds, so a key that is escaped wrongly is a missing object.
type ghBackend struct {
	// route maps a request to the key it asks for; false for a request the API does not serve.
	route   func(r *http.Request) (string, bool)
	objects map[string][]byte
	faults  map[string]storetest.Fault
	hangs   map[string]ghHang
	mu      sync.Mutex
}

func newGitHubBackend() *ghBackend {
	return newBackend(func(r *http.Request) (string, bool) {
		key, found := ghKeyOfPath(r.URL.EscapedPath())

		return key, found && r.URL.RawQuery == "ref=main" && r.Header.Get("Accept") == ghRawMedia
	})
}

// newBackend is a backend whose API is the route.
func newBackend(route func(r *http.Request) (string, bool)) *ghBackend {
	return &ghBackend{
		route:   route,
		objects: map[string][]byte{},
		faults:  map[string]storetest.Fault{},
		hangs:   map[string]ghHang{},
	}
}

// ghKeyOfPath maps a request path back to the key: the segments are unescaped one by one.
func ghKeyOfPath(escaped string) (string, bool) {
	rest, found := strings.CutPrefix(escaped, ghContentsPath)
	if !found {
		return "", false
	}

	parts := strings.Split(rest, "/")
	for i, part := range parts {
		plain, err := url.PathUnescape(part)
		if err != nil {
			return "", false
		}

		parts[i] = plain
	}

	return strings.Join(parts, "/"), true
}

func (b *ghBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key, found := b.route(r)
	if !found {
		http.NotFound(w, r)

		return
	}

	b.mu.Lock()
	fault, hang := b.faults[key], b.hangs[key]
	content, exists := b.objects[key]
	b.mu.Unlock()

	if ghFailWith(w, fault) {
		return
	}

	if hang.hang != nil && !hang.body && hang.hang.Block(r.Context()) != nil {
		return
	}

	if !exists {
		http.NotFound(w, r)

		return
	}

	ghServeObject(w, r, content, hang)
}

// ghServeObject answers 200 with the content and its ETag, or 304. A body hang stalls the answer half way.
func ghServeObject(w http.ResponseWriter, r *http.Request, content []byte, hang ghHang) {
	sum := sha256.Sum256(content)
	tag := `"` + hex.EncodeToString(sum[:]) + `"`
	w.Header().Set("ETag", tag)

	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(http.StatusNotModified)

		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	w.WriteHeader(http.StatusOK)

	if hang.hang == nil || !hang.body {
		_, err := w.Write(content)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}

		return
	}

	half := len(content) / 2

	_, err := w.Write(content[:half])
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if hang.hang.Block(r.Context()) == nil {
		_, err = w.Write(content[half:])
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	}
}

// ghFailWith answers a fault of the key, and tells whether it did.
func ghFailWith(w http.ResponseWriter, fault storetest.Fault) bool {
	switch fault {
	case storetest.FaultDenied:
		http.Error(w, "denied", http.StatusForbidden)
	case storetest.FaultTransient:
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	case storetest.FaultThrottled:
		// no Retry-After and no reset time: the suite arranges a fault of one key and reads another key at once, but the
		// store closes for the whole repository when the server names a time (see TestGitHubStore_Get_Gate)
		http.Error(w, "slow down", http.StatusTooManyRequests)
	case storetest.FaultNone:
		return false
	}

	return true
}

func (b *ghBackend) Put(key string, content []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.objects[key] = append([]byte(nil), content...)

	return nil
}

func (b *ghBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *ghBackend) Delete(key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.objects, key)

	return nil
}

func (b *ghBackend) Fail(key string, fault storetest.Fault) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.faults[key] = fault

	return nil
}

func (b *ghBackend) Hang(key string) (*storetest.Hang, error) { return b.ghHangFor(key, false), nil }

func (b *ghBackend) HangBody(key string) (*storetest.Hang, error) { return b.ghHangFor(key, true), nil }

func (*ghBackend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

func (b *ghBackend) ghHangFor(key string, body bool) *storetest.Hang {
	b.mu.Lock()
	defer b.mu.Unlock()

	hang := storetest.NewHang()
	b.hangs[key] = ghHang{hang: hang, body: body}

	return hang
}

func ghWaivers() storetest.Waivers {
	return storetest.NewWaivers().With(storetest.CapVersions, reasonGitHubNoVersions)
}

func TestConformance_GitHubStore(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "github", ghWaivers(), func(t *testing.T) storetest.Fixture {
		t.Helper()

		fake := newGitHubBackend()
		srv := httptest.NewServer(fake)

		store, err := newGitHubStore(&httpstore.GitHubConfig{RepositorySlug: ghSlug, Endpoint: srv.URL})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: fake, Unsupported: ghWaivers()}
	})

	assert.Equal(
		t,
		map[string]string{storetest.CaseVersionID: "versions: " + reasonGitHubNoVersions},
		report.Unsupported,
	)
	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
	assert.Contains(t, report.Ran, storetest.CaseBodyCancel)
	assert.Contains(t, report.Ran, "throttled-is-retryable-and-throttled")
}
