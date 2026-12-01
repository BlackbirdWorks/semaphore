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

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

var (
	errDown     = errors.New("the store is down")
	errNoBucket = errors.New("NoSuchBucket")
)

// memStore is an object store with a paged listing: a bucket in memory that counts its requests.
type memStore struct {
	manifestreader.NoLifecycle

	failErr       error
	objects       map[string][]byte
	denied        map[string]bool
	flaky         map[string]bool
	ghost         map[string]bool
	modified      map[string]time.Time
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
		ghost:      map[string]bool{},
		modified:   map[string]time.Time{},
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

// Get implements manifestreader.ObjectStore.
func (m *memStore) Get(_ context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.gets.Add(1)
	m.getsByKey[req.Key]++

	body, ok := m.objects[req.Key]

	switch {
	case m.missingBucket:
		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errNoBucket, Reason: manifestreader.ReasonDenied, Retryable: false,
		}
	case m.failGet:
		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errDown, Reason: manifestreader.ReasonError, Retryable: true,
		}
	case m.flaky[req.Key]:
		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errDown, Reason: manifestreader.ReasonError, Retryable: true,
		}
	case m.denied[req.Key]:
		return manifestreader.Object{}, &manifestreader.FetchError{
			Err: errDown, Reason: manifestreader.ReasonDenied, Retryable: false,
		}
	case !ok || m.ghost[req.Key]:
		return manifestreader.Object{}, manifestreader.ErrNotFound
	case req.ETag != "" && req.ETag == etagOf(body):
		m.notModified.Add(1)

		return manifestreader.Object{}, manifestreader.ErrNotModified
	case int64(len(body)) > req.Limit:
		return manifestreader.Object{}, manifestreader.ErrTooLarge
	}

	return manifestreader.Object{Bytes: slices.Clone(body), ETag: etagOf(body)}, nil
}

// List implements manifestreader.Lister: pages of pageSize keys, the token is the last key of the page before.
func (m *memStore) List(_ context.Context, req manifestreader.ListRequest) (manifestreader.ListPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lists.Add(1)
	m.tokens = append(m.tokens, req.Token)
	m.prefixes[req.Prefix]++

	if m.missingBucket {
		return manifestreader.ListPage{}, &manifestreader.FetchError{
			Err: errNoBucket, Reason: manifestreader.ReasonDenied, Retryable: false,
		}
	}

	if m.failList || (m.failListAfter > 0 && len(m.tokens) > m.failListAfter) {
		return manifestreader.ListPage{}, m.failErr
	}

	var entries []manifestreader.ListEntry

	for key, body := range m.objects {
		below := req.Delimiter == "/" && strings.Contains(strings.TrimPrefix(key, req.Prefix), "/")
		if strings.HasPrefix(key, req.Prefix) && key > req.Token && !below {
			entries = append(entries, manifestreader.ListEntry{
				Key: key, Marker: etagOf(body) + "/" + strconv.Itoa(len(body)), Size: int64(len(body)),
				Modified: m.modified[key],
			})
		}
	}

	slices.SortFunc(entries, func(a, b manifestreader.ListEntry) int { return strings.Compare(a.Key, b.Key) })

	size := m.pageSize
	if size <= 0 {
		size = manifestreader.MaxPage
	}

	page := manifestreader.ListPage{Entries: entries}
	if len(entries) > size {
		page.Entries = entries[:size]
		page.Next = entries[size-1].Key
	}

	return page, nil
}

// CanHead implements manifestreader.Lister.
func (m *memStore) CanHead() bool { return !m.noHead }

// Head implements manifestreader.Lister: the entry that a listing gives for the key.
func (m *memStore) Head(_ context.Context, key string) (manifestreader.ListEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.noHead {
		return manifestreader.ListEntry{}, manifestreader.ErrHeadUnsupported
	}

	m.heads.Add(1)
	m.headsByKey[key]++

	body, ok := m.objects[key]

	switch {
	case m.failHead:
		return manifestreader.ListEntry{}, m.failErr
	case !ok:
		return manifestreader.ListEntry{}, manifestreader.ErrNotFound
	}

	return manifestreader.ListEntry{
		Key:      key,
		Marker:   etagOf(body) + "/" + strconv.Itoa(len(body)),
		Size:     int64(len(body)),
		Modified: m.modified[key],
	}, nil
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

const (
	connSrc    = "src"
	setsPrefix = "flagsets/"
	fileA      = "flags/a.yaml"
	fileB      = "flags/b.yaml"
	setA       = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n"
	setB       = "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n"
)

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
