package manifestreader_test

import (
	"crypto/sha256"
	"encoding/hex"
	"cmp"
	"context"
	"slices"
	"sync"
	"time"


	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// wait is the bound of every wait of a test: a missing event fails the test instead of hanging it.
const (
	wait        = 10 * time.Second
	manifestKey = "tenant/a/manifests/stable.yaml"
)

func hexSum(content []byte) []byte {
	sum := sha256.Sum256(content)

	return []byte(hex.EncodeToString(sum[:]))
}

// call is one request the fake store received.
type call struct {
	Key       string
	ETag      string
	VersionID string
}

// fakeStore is an in-memory ObjectStore that records every call. The ETag of an object is derived from its
// content, so an unchanged object answers a conditional call with ErrNotModified.
type fakeStore struct {
	manifestreader.NoLifecycle

	objects     map[string][]byte
	etags       map[string]string
	fails       map[string][]error
	gate        func(ctx context.Context, key string)
	hang        map[string]bool
	hung        chan string
	order       *orderLog
	calls       []call
	inFlight    int
	maxInFlight int
	mu          sync.Mutex
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		order: &orderLog{}, objects: map[string][]byte{}, etags: map[string]string{}, fails: map[string][]error{},
		hang: map[string]bool{}, hung: make(chan string, 64),
	}
}

func etagOf(content []byte) string {
	return `"` + string(hexSum(content)) + `"`
}

func (f *fakeStore) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	key, etag, limit := req.Key, req.ETag, req.Limit

	f.mu.Lock()
	f.calls = append(f.calls, call{Key: key, ETag: etag, VersionID: req.VersionID})

	f.order.note(key)

	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	gate := f.gate
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()

	if gate != nil && key != manifestKey {
		gate(ctx, key)
	}

	f.mu.Lock()
	hang := f.hang[key]
	f.mu.Unlock()

	if hang {
		f.hung <- key

		<-ctx.Done()
	}

	if ctx.Err() != nil {
		return manifestreader.Object{}, ctx.Err()
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if queue := f.fails[key]; len(queue) > 0 {
		f.fails[key] = queue[1:]

		return manifestreader.Object{}, queue[0]
	}

	content, ok := f.objects[key]
	if !ok {
		return manifestreader.Object{}, manifestreader.ErrNotFound
	}

	if int64(len(content)) > limit {
		return manifestreader.Object{}, manifestreader.ErrTooLarge
	}

	if etag != "" && etag == f.etags[key] {
		return manifestreader.Object{}, manifestreader.ErrNotModified
	}

	return manifestreader.Object{Bytes: content, ETag: f.etags[key]}, nil
}

func (f *fakeStore) put(key string, content []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.objects[key] = content
	f.etags[key] = etagOf(content)
}

func (f *fakeStore) remove(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.objects, key)
	delete(f.etags, key)
}

// failNext makes the next calls of key fail with errs, one each.
func (f *fakeStore) failNext(key string, errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.fails[key] = append(f.fails[key], errs...)
}

// takeArrival returns the calls since the last take, in the order they arrived.
func (f *fakeStore) takeArrival() []call {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := f.calls
	f.calls = nil
	f.order.reset()

	return out
}

// takeCalls returns the calls since the last take with the objects in key order: concurrent downloads have no
// order of their own. The order between the manifest and the objects is not sorted away: a request for an object
// before the manifest sets badOrder, which the rig checks when it stops. Tests that assert the exact arrival
// order use takeArrival.
func (f *fakeStore) takeCalls() []call {
	return sortCalls(f.takeArrival())
}

// sortCalls orders calls the way takeCalls does.
func sortCalls(calls []call) []call {
	slices.SortStableFunc(calls, func(left, right call) int {
		am, bm := left.Key == manifestKey, right.Key == manifestKey
		if am != bm {
			if am {
				return -1
			}

			return 1
		}

		return cmp.Compare(left.Key, right.Key)
	})

	return calls
}

func (f *fakeStore) maxConcurrent() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.maxInFlight
}

func (f *fakeStore) active() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.inFlight
}

func (f *fakeStore) setHang(key string, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.hang[key] = on
}

// peekArrival returns the requests received and not taken yet, in arrival order, without taking them.
func (f *fakeStore) peekArrival() []call {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]call(nil), f.calls...)
}

// orderLog records, for all the stores that share it, whether an object was requested before the manifest of its
// round: a round always reads the manifest first.
type orderLog struct {
	sawManifest bool
	badOrder    bool
	mu          sync.Mutex
}

func (o *orderLog) note(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if key == manifestKey {
		o.sawManifest = true
	} else if !o.sawManifest {
		o.badOrder = true
	}
}

func (o *orderLog) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.sawManifest = false
}

func (o *orderLog) bad() bool {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.badOrder
}

// shareOrder makes other record into the same arrival log as f: the order is checked across stores.
func (f *fakeStore) shareOrder(other *fakeStore) { other.order = f.order }
