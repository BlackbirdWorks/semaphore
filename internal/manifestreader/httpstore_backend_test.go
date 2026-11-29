package manifestreader_test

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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// validators is what a test server sends to let a client ask "has it changed?".
type validators int

const (
	// validatorETag: an ETag that is the digest of the bytes, and If-None-Match.
	validatorETag validators = iota
	// validatorLastModified: no ETag; the modification time of the object, and If-Modified-Since.
	validatorLastModified
	// validatorNone: no validator at all; every request is a full answer.
	validatorNone
)

const httpBasePath = "/control/"

type httpEntry struct {
	mtime   time.Time
	content []byte
}

type httpHang struct {
	hang *storetest.Hang
	// body makes the answer start before it stalls
	body bool
}

// httpBackend is an HTTP file server of the tests: objects in memory, the validators of one kind, faults and hangs
// per key. It serves exactly the path the store builds, so a key that is escaped wrongly is a missing object.
type httpBackend struct {
	objects map[string]*httpEntry
	faults  map[string]storetest.Fault
	hangs   map[string]httpHang
	clockAt time.Time
	kind    validators
	mu      sync.Mutex
}

var _ storetest.Backend = (*httpBackend)(nil)

func newHTTPBackend(kind validators) *httpBackend {
	return &httpBackend{
		objects: map[string]*httpEntry{}, faults: map[string]storetest.Fault{}, hangs: map[string]httpHang{},
		kind: kind, clockAt: clocktest.Instant(),
	}
}

func digestTag(content []byte) string {
	sum := sha256.Sum256(content)

	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// keyOfPath maps a request path back to the key: the segments are unescaped one by one, so an escaped slash stays
// part of a segment.
func keyOfPath(escaped string) (string, bool) {
	rest, found := strings.CutPrefix(escaped, httpBasePath)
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

func (b *httpBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key, ok := keyOfPath(r.URL.EscapedPath())
	if !ok || r.URL.RawQuery != "" || r.Method != http.MethodGet {
		http.NotFound(w, r)

		return
	}

	b.mu.Lock()
	fault, hang, entry := b.faults[key], b.hangs[key], b.objects[key]

	var content []byte

	var mtime time.Time

	if entry != nil {
		content, mtime = append([]byte(nil), entry.content...), entry.mtime
	}
	b.mu.Unlock()

	switch fault {
	case storetest.FaultDenied:
		http.Error(w, "denied", http.StatusForbidden)

		return
	case storetest.FaultTransient:
		http.Error(w, "unavailable", http.StatusServiceUnavailable)

		return
	case storetest.FaultThrottled:
		w.Header().Set("Retry-After", "30")
		http.Error(w, "slow down", http.StatusTooManyRequests)

		return
	case storetest.FaultNone:
	}

	if hang.hang != nil && !hang.body && hang.hang.Block(r.Context()) != nil {
		return
	}

	if entry == nil {
		http.NotFound(w, r)

		return
	}

	if b.notModified(w, r, content, mtime) {
		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	w.WriteHeader(http.StatusOK)

	if hang.hang == nil || !hang.body {
		_, _ = w.Write(content)

		return
	}

	half := len(content) / 2
	_, _ = w.Write(content[:half])

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if hang.hang.Block(r.Context()) != nil {
		return
	}

	_, _ = w.Write(content[half:])
}

// notModified sets the validator headers of the kind and answers 304 when the request holds the current one.
func (b *httpBackend) notModified(w http.ResponseWriter, r *http.Request, content []byte, mtime time.Time) bool {
	switch b.kind {
	case validatorETag:
		tag := digestTag(content)
		w.Header().Set("ETag", tag)

		if r.Header.Get("If-None-Match") == tag {
			w.WriteHeader(http.StatusNotModified)

			return true
		}
	case validatorLastModified:
		w.Header().Set("Last-Modified", mtime.UTC().Format(http.TimeFormat))

		since, err := http.ParseTime(r.Header.Get("If-Modified-Since"))
		if err == nil && !mtime.After(since) {
			w.WriteHeader(http.StatusNotModified)

			return true
		}
	case validatorNone:
	}

	return false
}

// write stores the object. A new modification time is a second later than any before: a real write changes it.
func (b *httpBackend) write(key string, content []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.clockAt = b.clockAt.Add(time.Second)
	b.objects[key] = &httpEntry{content: append([]byte(nil), content...), mtime: b.clockAt}
}

func (b *httpBackend) Put(key string, content []byte) error {
	b.write(key, content)

	return nil
}

// Overwrite is a rewrite in place: on a real file server it changes the modification time too, unless a tool puts
// it back (see TestHTTPStore_LastModifiedCannotSeeARewriteThatKeepsTheDate).
func (b *httpBackend) Overwrite(key string, content []byte) error {
	b.write(key, content)

	return nil
}

func (b *httpBackend) Delete(key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.objects, key)

	return nil
}

func (b *httpBackend) Fail(key string, fault storetest.Fault) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.faults[key] = fault

	return nil
}

func (b *httpBackend) Hang(key string) (*storetest.Hang, error) { return b.hangOf(key, false), nil }

func (b *httpBackend) HangBody(key string) (*storetest.Hang, error) { return b.hangOf(key, true), nil }

func (b *httpBackend) hangOf(key string, body bool) *storetest.Hang {
	b.mu.Lock()
	defer b.mu.Unlock()

	hang := storetest.NewHang()
	b.hangs[key] = httpHang{hang: hang, body: body}

	return hang
}

func (*httpBackend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

const (
	reasonHTTPNoVersions = "a file over HTTP has no versions"
	reasonLastModified   = "the tag holds the modification time of the object: the same bytes written again " +
		"give another tag"
)

func httpWaivers(kind validators) storetest.Waivers {
	waivers := storetest.NewWaivers().With(storetest.CapVersions, reasonHTTPNoVersions)

	if kind == validatorLastModified {
		waivers.With(storetest.CapContentAddressedETag, reasonLastModified)
	}

	return waivers
}

func httpFixtureOf(kind validators) func(*testing.T) storetest.Fixture {
	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		backend := newHTTPBackend(kind)
		srv := httptest.NewServer(backend)

		store, err := manifestreader.NewHTTPStore(&manifestreader.HTTPStoreConfig{
			BaseURL: srv.URL + httpBasePath, MaxRedirects: -1,
		})
		require.NoError(t, err)

		t.Cleanup(func() {
			store.CloseIdleConnections()
			srv.Close()
		})

		return storetest.Fixture{Store: store, Backend: backend, Unsupported: httpWaivers(kind)}
	}
}

var httpVariants = []struct {
	name string
	kind validators
}{
	{name: "http-etag", kind: validatorETag},
	{name: "http-last-modified", kind: validatorLastModified},
	{name: "http-no-validator", kind: validatorNone},
}

func TestConformance_HTTPStore(t *testing.T) {
	t.Parallel()

	for _, variant := range httpVariants {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, variant.name, httpWaivers(variant.kind), httpFixtureOf(variant.kind))

			wantUnsupported := map[string]string{caseVersionsName: "versions: " + reasonHTTPNoVersions}
			if variant.kind == validatorLastModified {
				wantUnsupported["etag-is-content-addressed"] = "content-addressed-etag: " + reasonLastModified
			}

			assert.Equal(t, wantUnsupported, report.Unsupported)
			assert.ElementsMatch(t, ranCases(report.Unsupported), report.Ran)
			assert.Contains(t, report.Ran, caseKeyRefusalName)
			assert.Contains(t, report.Ran, caseBodyCancelName, "a stalled body is cancelled")
			assert.Contains(t, report.Ran, "denied-is-not-retryable")
			assert.Contains(t, report.Ran, "throttled-is-retryable-and-throttled")
		})
	}
}

func TestReaderConformance_HTTPStore(t *testing.T) {
	t.Parallel()

	for _, variant := range httpVariants {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()

			readertest.Run(t, variant.name, httpFixtureOf(variant.kind))
		})
	}
}
