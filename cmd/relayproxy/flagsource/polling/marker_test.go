package polling_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// racing is a store whose reads are not the listing: before a read of the key it runs a step (a write that comes
// between the listing and the read), and the answer of a read may be an older or an unconditional "not modified" one.
type racing struct {
	*memStore

	// before runs once, at the first read of the key, before the read.
	before func()
	// older is served once for a read of the key, with the marker of its own bytes: a replica that is behind.
	older string
	key   string
	mu    sync.Mutex
	// notModified makes the first conditional read of the key answer "not modified" whatever the object is.
	notModified bool
}

func (r *racing) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if req.Key != r.key {
		return r.memStore.Get(ctx, req)
	}

	r.mu.Lock()
	before, older, stale := r.before, r.older, r.notModified && req.ETag != ""
	r.before, r.older = nil, ""

	if stale {
		r.notModified = false
	}
	r.mu.Unlock()

	if before != nil {
		before()
	}

	switch {
	case stale:
		return objectstore.Object{}, objectstore.ErrNotModified
	case older != "":
		body := []byte(older)

		tag := etagOf(body)

		return objectstore.Object{Bytes: body, ETag: tag, Marker: tag + "/" + strconv.Itoa(len(body))}, nil
	}

	return r.memStore.Get(ctx, req)
}

// flagBytesOf is the content of the flag file of the last flag set file event, "" when there is none.
func flagBytesOf(events []flagsource.Event, key string) string {
	for i := range slices.Backward(events) {
		event := &events[i]

		if event.Kind != flagsource.KindSet {
			continue
		}

		for _, file := range event.Files {
			if file.Ref.Key == key {
				return string(file.Bytes)
			}
		}
	}

	return ""
}

// A flag file is stored under the marker of the bytes that were read, not under the marker of the listing: the bytes
// of an object that the listing named are not always the bytes that the read returns (issue 322).
func TestSource_Poll_MarkerOfTheBodyRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// build makes the store of the pass; between runs the object the store holds, then the pass is run again.
		build     func(store *memStore) *racing
		between   func(store *memStore)
		wantFirst string
		wantLast  string
	}{
		{
			name: "the read returns an older version than the listing named",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, older: flagFile(1)}
			},
			wantFirst: flagFile(1),
			wantLast:  flagFile(2),
		},
		{
			name: "the object is written between the listing and the read, then written back",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, before: func() { store.put(fileA, flagFile(3)) }}
			},
			between:   func(store *memStore) { store.put(fileA, flagFile(2)) },
			wantFirst: flagFile(3),
			wantLast:  flagFile(2),
		},
		{
			name: "a not modified answer from a replica that is behind",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, notModified: true}
			},
			between:   func(store *memStore) { store.put(fileA, flagFile(5)) },
			wantFirst: flagFile(2),
			wantLast:  flagFile(5),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{fileA: flagFile(2), setsPrefix + "a.yaml": setA})
			racer := tt.build(store)

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connSrc: {Store: racer, Lister: store}},
				Sources:  []polling.SourceSpec{sourceSpec()},
			})
			require.NoError(t, err)

			events, err := pass(t, src)
			require.NoError(t, err)

			assert.Equal(t, tt.wantFirst, flagBytesOf(events, fileA), "the first pass")

			if tt.between != nil {
				tt.between(store)
			}

			// two passes: the first may only learn that its bytes are not the listing's, the next holds the object
			var last string

			for range 2 {
				events, err = pass(t, src)
				require.NoError(t, err)

				if got := flagBytesOf(events, fileA); got != "" {
					last = got
				}
			}

			assert.Equal(t, tt.wantLast, last, "the bytes the consumer ends on")
		})
	}
}
