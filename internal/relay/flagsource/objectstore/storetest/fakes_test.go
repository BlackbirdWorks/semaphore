package storetest_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// wait is the bound of every wait of a test: a missing event fails the test instead of hanging it.
const (
	wait       = 10 * time.Second
	flagSetKey = "tenant/a/flagsets/stable.yaml"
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
	objectstore.NoLifecycle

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

func (f *fakeStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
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

	if gate != nil && key != flagSetKey {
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
		return objectstore.Object{}, fmt.Errorf("context: %w", ctx.Err())
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if queue := f.fails[key]; len(queue) > 0 {
		f.fails[key] = queue[1:]

		return objectstore.Object{}, queue[0]
	}

	content, ok := f.objects[key]
	if !ok {
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	if int64(len(content)) > limit {
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	if etag != "" && etag == f.etags[key] {
		return objectstore.Object{}, objectstore.ErrNotModified
	}

	return objectstore.Object{Bytes: content, ETag: f.etags[key]}, nil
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

// orderLog records, for all the stores that share it, whether an object was requested before the flag set file of its
// round: a round always reads the flag set file first.
type orderLog struct {
	sawFlagSet bool
	badOrder   bool
	mu         sync.Mutex
}

func (o *orderLog) note(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if key == flagSetKey {
		o.sawFlagSet = true
	} else if !o.sawFlagSet {
		o.badOrder = true
	}
}
