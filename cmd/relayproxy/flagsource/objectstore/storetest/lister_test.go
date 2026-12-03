package storetest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

var errNoKey = errors.New("no such key")

// memLister is a store that lists, in memory, with a marker that is a version number.
type memLister struct {
	objectstore.NoLifecycle

	objects map[string][]byte
	version map[string]int
	head    bool
	noTime  bool
	mu      sync.Mutex
}

var (
	_ objectstore.Lister      = (*memLister)(nil)
	_ storetest.Backend       = (*memLister)(nil)
	_ objectstore.ObjectStore = (*memLister)(nil)
)

func newMemLister(head bool) *memLister {
	return &memLister{objects: map[string][]byte{}, version: map[string]int{}, head: head}
}

func (m *memLister) Put(key string, content []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.objects[key] = slices.Clone(content)
	m.version[key]++

	return nil
}

func (m *memLister) Overwrite(key string, content []byte) error { return m.Put(key, content) }

func (m *memLister) Delete(key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.objects, key)

	return nil
}

func (*memLister) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*memLister) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*memLister) HangBody(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*memLister) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

func (m *memLister) Get(_ context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	content, ok := m.objects[req.Key]
	if !ok {
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	return objectstore.Object{Bytes: slices.Clone(content), Marker: strconv.Itoa(m.version[req.Key])}, nil
}

func (m *memLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if ctx.Err() != nil {
		return objectstore.ListPage{}, fmt.Errorf("list: %w", ctx.Err())
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	var page objectstore.ListPage

	for _, key := range slices.Sorted(func(yield func(string) bool) {
		for key := range m.objects {
			if !yield(key) {
				return
			}
		}
	}) {
		rest, found := strings.CutPrefix(key, req.Prefix)
		if !found || key <= req.Token || req.Delimiter != "" && strings.Contains(rest, req.Delimiter) {
			continue
		}

		if len(page.Entries) == objectstore.PageSize(req.Limit) {
			page.Next = page.Entries[len(page.Entries)-1].Key

			break
		}

		page.Entries = append(page.Entries, m.entry(key))
	}

	return page, nil
}

func (m *memLister) CanHead() bool { return m.head }

func (m *memLister) Head(_ context.Context, key string) (objectstore.ListEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.head {
		return objectstore.ListEntry{}, objectstore.ErrHeadUnsupported
	}

	if _, ok := m.objects[key]; !ok {
		return objectstore.ListEntry{}, errors.Join(objectstore.ErrNotFound, errNoKey)
	}

	return m.entry(key), nil
}

func (m *memLister) entry(key string) objectstore.ListEntry {
	entry := objectstore.ListEntry{
		Key: key, Marker: strconv.Itoa(m.version[key]), Size: int64(len(m.objects[key])),
		Modified: time.Unix(1, 0),
	}

	if m.noTime {
		entry.Modified = time.Time{}
	}

	return entry
}

func TestRunLister(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		noTime string
		head   bool
	}{
		{name: "with a Head", head: true},
		{name: "without a Head"},
		{name: "a store that keeps no time", head: true, noTime: "the store keeps no time"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			storetest.RunLister(t, "memory", func(*testing.T) storetest.ListerFixture {
				store := newMemLister(tt.head)
				store.noTime = tt.noTime != ""

				return storetest.ListerFixture{Store: store, Lister: store, Backend: store, NoModified: tt.noTime}
			})
		})
	}
}
