package directsource_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

var _ manifestreader.ObjectStore = (*memStore)(nil)

var errListDown = errors.New("the store is down")

// memStore is an object store with a listing: a bucket in memory that counts its requests.
type memStore struct {
	manifestreader.NoLifecycle

	objects map[string][]byte
	// denied are the keys the store refuses to read, as S3 does for a key it does not allow.
	denied map[string]bool
	// deniedList are the prefixes the store refuses to list; limits is the largest limit asked for each prefix and
	// getsByKey the reads of each key. Guarded by mu.
	deniedList  map[string]bool
	retryList   map[string]bool
	limits      map[string]int
	getsByKey   map[string]int
	lists, gets atomic.Int64
	notModified atomic.Int64
	mu          sync.Mutex
	// failList and failGet make the store fail; guarded by mu.
	failList, failGet bool
}

func newMemStore(files map[string]string) *memStore {
	store := &memStore{objects: map[string][]byte{}}
	for key, body := range files {
		store.objects[key] = []byte(body)
	}

	return store
}

func etagOf(body []byte) string {
	sum := sha256.Sum256(body)

	return `"` + hex.EncodeToString(sum[:8]) + `"`
}

// Get implements manifestreader.ObjectStore.
func (m *memStore) Get(_ context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.gets.Add(1)

	if m.getsByKey == nil {
		m.getsByKey = map[string]int{}
	}

	m.getsByKey[req.Key]++

	body, ok := m.objects[req.Key]

	switch {
	case m.failGet:
		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errListDown, Reason: manifestreader.ReasonError, Retryable: true,
		}
	case m.denied[req.Key]:
		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errListDown, Reason: manifestreader.ReasonDenied, Retryable: false,
		}
	case !ok:
		return manifestreader.Object{}, manifestreader.ErrNotFound
	case req.ETag != "" && req.ETag == etagOf(body):
		m.notModified.Add(1)

		return manifestreader.Object{}, manifestreader.ErrNotModified
	case int64(len(body)) > req.Limit:
		return manifestreader.Object{}, manifestreader.ErrTooLarge
	}

	return manifestreader.Object{Bytes: slices.Clone(body), ETag: etagOf(body)}, nil
}

// List implements manifestreader.Lister.
func (m *memStore) List(_ context.Context, req manifestreader.ListRequest) ([]manifestreader.ListEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lists.Add(1)

	if m.limits == nil {
		m.limits = map[string]int{}
	}

	m.limits[req.Prefix] = max(m.limits[req.Prefix], req.Limit)

	if m.deniedList[req.Prefix] {
		return nil, &manifestreader.FetchError{Err: errListDown, Reason: manifestreader.ReasonDenied, Retryable: false}
	}

	if m.failList || m.retryList[req.Prefix] {
		return nil, &manifestreader.FetchError{Err: errListDown, Reason: manifestreader.ReasonError, Retryable: true}
	}

	var entries []manifestreader.ListEntry

	for key, body := range m.objects {
		if strings.HasPrefix(key, req.Prefix) {
			entries = append(entries, manifestreader.ListEntry{
				Key: key, Marker: etagOf(body) + "/" + strconv.Itoa(len(body)), Size: int64(len(body)),
			})
		}
	}

	slices.SortFunc(entries, func(a, b manifestreader.ListEntry) int { return strings.Compare(a.Key, b.Key) })

	if len(entries) > req.Limit {
		return nil, manifestreader.ErrTooManyKeys
	}

	return entries, nil
}

func (m *memStore) put(key, body string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.objects[key] = []byte(body)
}

func (m *memStore) remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.objects, key)
}

func (m *memStore) down(list, get bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.failList, m.failGet = list, get
}

func flagFile(value int) string {
	return fmt.Sprintf("f:\n  variations: {v: %d}\n  defaultRule: {variation: v}\n", value)
}

const (
	connSrc    = "src"
	setsPrefix = "flagsets/"
	okKey      = "flagsets/ok.yaml"
	setOneKey  = "flagsets/one.yaml"
	fileA      = "flags/a.yaml"
	fileB      = "flags/b.yaml"
	setA       = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n"
	setB       = "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n"
	// evilProd takes the name and the API key of setProd for another flag file.
	evilProd = "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
	// heldProd is the start of the reason of a name that setProd released.
	heldProd = "held for src/flagsets/prod.yaml until"
	setProd  = "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/a.yaml}\n"
)

// newSource builds a source on the stores, by connection name, with the sources of the spec.
func newSource(t *testing.T, stores map[string]*memStore, sources ...directsource.SourceSpec) *directsource.Source {
	t.Helper()

	backends := map[string]directsource.Backend{}
	for name, store := range stores {
		backends[name] = directsource.Backend{Store: store, Lister: store}
	}

	src, err := directsource.New(&directsource.Config{
		Backends: backends, Spec: directsource.Spec{Sources: sources}, Concurrency: 2,
	})
	require.NoError(t, err)

	return src
}

// round runs one round as the reader does: a conditional read of the manifest key.
func round(src *directsource.Source, etag string) (manifestreader.Object, error) {
	return src.Get(context.Background(), manifestreader.GetRequest{
		Key: directsource.ManifestKey, ETag: etag, Limit: controlplane.DefaultMaxManifestBytes,
	})
}

func decode(t *testing.T, obj manifestreader.Object) *controlplane.Manifest {
	t.Helper()

	manifest, _, err := controlplane.UnmarshalManifest(obj.Bytes)
	require.NoError(t, err)

	return manifest
}

// syncLog is a log destination that several goroutines write.
type syncLog struct {
	buf strings.Builder
	mu  sync.Mutex
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

func (m *memStore) getsOf(key string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getsByKey[key]
}

func (m *memStore) limitOf(prefix string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.limits[prefix]
}

// fakeClock is a clock a test moves, so nothing sleeps.
type fakeClock struct {
	now atomic.Int64
}

func newFakeClock() *fakeClock {
	clk := &fakeClock{}
	clk.now.Store(time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC).UnixNano())

	return clk
}

func (c *fakeClock) Now() time.Time { return time.Unix(0, c.now.Load()).UTC() }

func (c *fakeClock) Advance(d time.Duration) { c.now.Add(int64(d)) }

// newSourceWith is newSource with a change to the configuration.
func newSourceWith(
	t *testing.T, stores map[string]*memStore, tune func(*directsource.Config), sources ...directsource.SourceSpec,
) *directsource.Source {
	t.Helper()

	backends := map[string]directsource.Backend{}
	for name, store := range stores {
		backends[name] = directsource.Backend{Store: store, Lister: store}
	}

	cfg := &directsource.Config{
		Backends: backends, Spec: directsource.Spec{Sources: sources}, Concurrency: 2,
	}
	tune(cfg)

	src, err := directsource.New(cfg)
	require.NoError(t, err)

	return src
}
