// Package cloudfake holds fakes of the two cloud object stores the control plane reads: the media download of the
// Google Cloud Storage JSON API and the Get Blob request of Azure Blob Storage. Each fake is an http.Handler and a
// storetest.Backend, with the faults and hangs the conformance suites arrange.
package cloudfake

import (
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
)

// cloudObject is one version of an object of the fake object stores.
type cloudObject struct {
	content []byte
	id      int64
}

// cloudHang is a key whose reads stall: before the answer, or after the first half of the body.
type cloudHang struct {
	hang *storetest.Hang
	body bool
}

// cloudObjects is the state both fake object stores serve: every version of every key, the current one, and the
// faults and hangs the conformance suite arranges per key. Ids grow by one for every write, as generations do.
type cloudObjects struct {
	versions map[string][]cloudObject
	current  map[string]int64
	faults   map[string]storetest.Fault
	hangs    map[string]cloudHang
	next     int64
	mu       sync.Mutex
	down     atomic.Bool
}

// GoDown makes every later request fail with 503: the service is unreachable.
func (c *cloudObjects) GoDown() { c.down.Store(true) }

func newCloudObjects() *cloudObjects {
	return &cloudObjects{
		versions: map[string][]cloudObject{}, current: map[string]int64{}, faults: map[string]storetest.Fault{},
		hangs: map[string]cloudHang{},
	}
}

func (c *cloudObjects) put(key string, content []byte) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.next++
	c.versions[key] = append(c.versions[key], cloudObject{id: c.next, content: append([]byte(nil), content...)})
	c.current[key] = c.next

	return c.next
}

func (c *cloudObjects) remove(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.current, key)
}

// lookup returns the version of key (zero: the current one).
func (c *cloudObjects) lookup(key string, id int64) (cloudObject, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if id == 0 {
		id = c.current[key]
	}

	for _, version := range c.versions[key] {
		if version.id == id && id != 0 {
			return version, true
		}
	}

	return cloudObject{}, false
}

func (c *cloudObjects) fault(key string) storetest.Fault {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.faults[key]
}

func (c *cloudObjects) hangOf(key string) cloudHang {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.hangs[key]
}

func (c *cloudObjects) arrange(key string, body bool) *storetest.Hang {
	c.mu.Lock()
	defer c.mu.Unlock()

	hang := storetest.NewHang()
	c.hangs[key] = cloudHang{hang: hang, body: body}

	return hang
}

func (c *cloudObjects) failWith(key string, fault storetest.Fault) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.faults[key] = fault
}

// serveCloudBody answers 200 with the content (the headers are the caller's). A body hang stalls the answer after the
// first half left.
func serveCloudBody(w http.ResponseWriter, r *http.Request, content []byte, hang cloudHang) {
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
