package polling_test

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

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const (
	connSrc    = "src"
	setsPrefix = "flagsets/"
	fileA      = "flags/a.yaml"
	fileB      = "flags/b.yaml"
	setA       = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n"
	setB       = "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n"
)

var (
	errDown     = errors.New("the store is down")
	errNoBucket = errors.New("NoSuchBucket")
)

// memStore is an object store with a paged listing: a bucket in memory that counts its requests.
type memStore struct {
	objectstore.NoLifecycle

	failErr error
	// getErr, when set, is what every read of an object fails with.
	getErr   error
	objects  map[string][]byte
	denied   map[string]bool
	flaky    map[string]bool
	loading  map[string]bool
	changing map[string]bool
	ghost    map[string]bool
	modified map[string]time.Time
	// listedAs is the marker that a listing and a HEAD give for a key, whatever its bytes: a store whose marker does not
	// move with a write. unlisted is a prefix whose listings and HEADs fail with failErr.
	listedAs      map[string]string
	unlisted      string
	getsByKey     map[string]int
	headsByKey    map[string]int
	prefixes      map[string]int
	tokens        []string
	failListAfter int
	pageSize      int
	lists         atomic.Int64
	gets          atomic.Int64
	heads         atomic.Int64
	notModified   atomic.Int64
	mu            sync.Mutex
	failList      bool
	failGet       bool
	// noHead makes the store one without a request for one key; failHead makes every such request fail with failErr.
	noHead   bool
	failHead bool
	// missingBucket makes the store a bucket that does not exist: a HEAD has no body, so it says only that the key is
	// missing; a list and a read name the bucket.
	missingBucket bool
}

func newMemStore(files map[string]string) *memStore {
	store := &memStore{
		objects:    map[string][]byte{},
		getsByKey:  map[string]int{},
		headsByKey: map[string]int{},
		prefixes:   map[string]int{},
		denied:     map[string]bool{},
		flaky:      map[string]bool{},
		loading:    map[string]bool{},
		changing:   map[string]bool{},
		ghost:      map[string]bool{},
		modified:   map[string]time.Time{},
		listedAs:   map[string]string{},
	}
	for key, body := range files {
		store.objects[key] = []byte(body)
	}

	return store
}

func etagOf(body []byte) string {
	sum := sha256.Sum256(body)

	return `"` + hex.EncodeToString(sum[:8]) + `"`
}

// Get implements objectstore.ObjectStore.
func (m *memStore) Get(_ context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.gets.Add(1)
	m.getsByKey[req.Key]++

	body, ok := m.objects[req.Key]

	switch {
	case m.missingBucket:
		return objectstore.Object{}, &objectstore.FetchError{
			Err: errNoBucket, Reason: objectstore.ReasonDenied, Retryable: false,
		}
	case m.getErr != nil:
		return objectstore.Object{}, m.getErr
	case m.failGet:
		return objectstore.Object{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonError, Retryable: true,
		}
	case m.flaky[req.Key]:
		return objectstore.Object{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonError, Retryable: true,
		}
	case m.loading[req.Key]:
		return objectstore.Object{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonLoading, Retryable: true,
		}
	case m.changing[req.Key]:
		return objectstore.Object{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonChanging, Retryable: true,
		}
	case m.denied[req.Key]:
		return objectstore.Object{}, &objectstore.FetchError{
			Err: errDown, Reason: objectstore.ReasonDenied, Retryable: false,
		}
	case !ok || m.ghost[req.Key]:
		return objectstore.Object{}, objectstore.ErrNotFound
	case req.ETag != "" && req.ETag == etagOf(body):
		m.notModified.Add(1)

		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(body)) > req.Limit:
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{
		Bytes: slices.Clone(body), ETag: etagOf(body), Marker: etagOf(body) + "/" + strconv.Itoa(len(body)),
		Modified: m.modified[req.Key],
	}, nil
}

// List implements objectstore.Lister: pages of pageSize keys, the token is the last key of the page before.
func (m *memStore) List(_ context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lists.Add(1)
	m.tokens = append(m.tokens, req.Token)
	m.prefixes[req.Prefix]++

	if m.missingBucket {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: errNoBucket, Reason: objectstore.ReasonDenied, Retryable: false,
		}
	}

	if m.listFails(req.Prefix) {
		return objectstore.ListPage{}, m.failErr
	}

	var entries []objectstore.ListEntry

	for key, body := range m.objects {
		below := req.Delimiter == "/" && strings.Contains(strings.TrimPrefix(key, req.Prefix), "/")
		if strings.HasPrefix(key, req.Prefix) && key > req.Token && !below {
			entries = append(entries, objectstore.ListEntry{
				Key: key, Marker: m.markerOf(key, body), Size: int64(len(body)),
				Modified: m.modified[key],
			})
		}
	}

	slices.SortFunc(entries, func(a, b objectstore.ListEntry) int { return strings.Compare(a.Key, b.Key) })

	size := m.pageSize
	if size <= 0 {
		size = objectstore.MaxPage
	}

	page := objectstore.ListPage{Entries: entries}
	if len(entries) > size {
		page.Entries = entries[:size]
		page.Next = entries[size-1].Key
	}

	return page, nil
}

// CanHead implements objectstore.Lister.
func (m *memStore) CanHead() bool { return !m.noHead }

// Head implements objectstore.Lister: the entry that a listing gives for the key.
func (m *memStore) Head(_ context.Context, key string) (objectstore.ListEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.noHead {
		return objectstore.ListEntry{}, objectstore.ErrHeadUnsupported
	}

	m.heads.Add(1)
	m.headsByKey[key]++

	body, ok := m.objects[key]

	switch {
	case m.failHead || m.isUnlisted(key):
		return objectstore.ListEntry{}, m.failErr
	case !ok:
		return objectstore.ListEntry{}, objectstore.ErrNotFound
	}

	return objectstore.ListEntry{
		Key:      key,
		Marker:   m.markerOf(key, body),
		Size:     int64(len(body)),
		Modified: m.modified[key],
	}, nil
}

// listFails tells that a listing of the prefix fails now; the caller holds the lock.
func (m *memStore) listFails(prefix string) bool {
	return m.failList || m.isUnlisted(prefix) || (m.failListAfter > 0 && len(m.tokens) > m.failListAfter)
}

// isUnlisted tells that the name is below the prefix that cannot be listed; the caller holds the lock.
func (m *memStore) isUnlisted(name string) bool {
	return m.unlisted != "" && strings.HasPrefix(name, m.unlisted)
}

// markerOf is the marker of a listing; the caller holds the lock.
func (m *memStore) markerOf(key string, body []byte) string {
	if marker, ok := m.listedAs[key]; ok {
		return marker
	}

	return etagOf(body) + "/" + strconv.Itoa(len(body))
}

func (m *memStore) put(key, body string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.objects[key] = []byte(body)
}

// setModified sets the date that the store reports for the flag file fileA, in a listing and in a read.
func (m *memStore) setModified(modified time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.modified[fileA] = modified
}

func (m *memStore) remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.objects, key)
}

func (m *memStore) getsOf(key string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.getsByKey[key]
}

// listsOf is the number of listings of the prefix.
func (m *memStore) listsOf(prefix string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.prefixes[prefix]
}

func (m *memStore) listTokens() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.tokens)
}

func flagFile(value int) string {
	return "f:\n  variations: {v: " + strconv.Itoa(value) + "}\n  defaultRule: {variation: v}\n"
}

func sourceSpec() polling.SourceSpec {
	return polling.SourceSpec{Connection: connSrc, Prefix: setsPrefix}
}

// newSource builds a source on the store, with the default source spec and a change of the configuration.
func newSource(t *testing.T, store *memStore, tune func(*polling.Config)) *polling.Source {
	t.Helper()

	cfg := &polling.Config{
		Backends: map[string]polling.Backend{
			connSrc: {Store: store, Lister: store},
		},
		Sources:     []polling.SourceSpec{sourceSpec()},
		Concurrency: 2,
	}

	if tune != nil {
		tune(cfg)
	}

	src, err := polling.New(cfg)
	require.NoError(t, err)

	return src
}

// pass runs one pass and returns its events (a failed pass returns the error and no event).
func pass(t *testing.T, src *polling.Source) ([]flagsource.Event, error) {
	t.Helper()

	out := make(chan flagsource.Event, 4096)
	err := src.Poll(t.Context(), out)

	close(out)

	var events []flagsource.Event
	for ev := range out {
		events = append(events, ev)
	}

	if err != nil {
		return events, fmt.Errorf("pass: %w", err)
	}

	return events, nil
}

// kinds is the kinds of the events, for a short assertion.
func kinds(events []flagsource.Event) []flagsource.Kind {
	out := make([]flagsource.Kind, len(events))
	for i := range events {
		out[i] = events[i].Kind
	}

	return out
}

// headsOf is the number of requests for the one key.
func (m *memStore) headsOf(key string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.headsByKey[key]
}
