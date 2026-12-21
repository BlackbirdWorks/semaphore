// Package cloudfake holds fakes of the two cloud object stores the relay reads: the media download of the
// Google Cloud Storage JSON API and the Get Blob request of Azure Blob Storage. Each fake is an [http.Handler] and a
// [storetest.Backend], with the faults and hangs the conformance suites arrange.
package cloudfake

import (
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

// halfDivisor splits a body in two: a stalled body leaves after its first half.
const halfDivisor = 2

var _ storetest.Backend = (*objects)(nil)

// object is one version of an object of the fakes.
type object struct {
	content []byte
	id      int64
}

// hang is a key whose reads stall: before the answer, or after the first half of the body.
type hang struct {
	hang *storetest.Hang
	body bool
}

// objects is the state both fakes serve: every version of every key, the current one, and the faults and hangs the
// conformance suite arranges per key. Ids grow by one for every write, as generations do. It is the
// [storetest.Backend] of both fakes.
type objects struct {
	versions  map[string][]object
	current   map[string]int64
	faults    map[string]storetest.Fault
	hangs     map[string]hang
	versionID func(id int64) string
	prefix    string
	next      int64
	mu        sync.Mutex
	down      atomic.Bool
}

func newObjects(prefix string, versionID func(int64) string) *objects {
	out := &objects{
		versions: map[string][]object{}, current: map[string]int64{}, faults: map[string]storetest.Fault{},
		hangs: map[string]hang{}, versionID: versionID,
	}

	if prefix != "" {
		out.prefix = prefix + "/"
	}

	return out
}

// GoDown makes every later request fail with 503: the service is unreachable.
func (o *objects) GoDown() { o.down.Store(true) }

// Put writes the object below the prefix of the fake.
func (o *objects) Put(key string, content []byte) error {
	o.write(o.prefix+key, content)

	return nil
}

// Overwrite writes the object again.
func (o *objects) Overwrite(key string, content []byte) error { return o.Put(key, content) }

// PutVersion writes the object and returns the id of the new version.
func (o *objects) PutVersion(key string, content []byte) (string, error) {
	return o.versionID(o.write(o.prefix+key, content)), nil
}

// Delete removes the current version; the older ones stay readable by their id.
func (o *objects) Delete(key string) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	delete(o.current, o.prefix+key)

	return nil
}

// Fail arranges the fault for the reads of the key.
func (o *objects) Fail(key string, fault storetest.Fault) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.faults[o.prefix+key] = fault

	return nil
}

// Hang makes the reads of the key stall before the answer.
func (o *objects) Hang(key string) (*storetest.Hang, error) { return o.arrange(key, false), nil }

// HangBody makes the reads of the key stall in the middle of the body.
func (o *objects) HangBody(key string) (*storetest.Hang, error) { return o.arrange(key, true), nil }

// PutOutside writes an object at the full name, with no prefix of the fake: what a listing of the prefix never shows.
func (o *objects) PutOutside(name string, content []byte) { o.write(name, content) }

func (o *objects) write(name string, content []byte) int64 {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.next++
	o.versions[name] = append(o.versions[name], object{id: o.next, content: append([]byte(nil), content...)})
	o.current[name] = o.next

	return o.next
}

// lookup returns the version of the object (zero: the current one).
func (o *objects) lookup(name string, id int64) (object, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if id == 0 {
		id = o.current[name]
	}

	for _, version := range o.versions[name] {
		if version.id == id && id != 0 {
			return version, true
		}
	}

	return object{}, false
}

func (o *objects) faultOf(name string) storetest.Fault {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.faults[name]
}

func (o *objects) hangOf(name string) hang {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.hangs[name]
}

func (o *objects) arrange(key string, body bool) *storetest.Hang {
	o.mu.Lock()
	defer o.mu.Unlock()

	stalled := storetest.NewHang()
	o.hangs[o.prefix+key] = hang{hang: stalled, body: body}

	return stalled
}

// stalled blocks the read of the name that hangs before the answer, and tells whether its context ended.
func (o *objects) stalled(r *http.Request, name string) bool {
	h := o.hangOf(name)

	return h.hang != nil && !h.body && h.hang.Block(r.Context()) != nil
}

// serveBody answers 200 with the content (the headers are the caller's). A body hang stalls the answer after the
// first half left.
func serveBody(w http.ResponseWriter, r *http.Request, content []byte, stall hang) {
	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	w.WriteHeader(http.StatusOK)

	if stall.hang == nil || !stall.body {
		_, err := w.Write(content)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}

		return
	}

	half := len(content) / halfDivisor

	_, err := w.Write(content[:half])
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if stall.hang.Block(r.Context()) != nil {
		return
	}

	_, err = w.Write(content[half:])
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}
}
