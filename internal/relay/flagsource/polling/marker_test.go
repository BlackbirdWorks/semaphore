package polling_test

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// racing is a store whose reads are not the listing: before a read of the key it runs a step (a write that comes
// between the listing and the read), and the answer of a read may be an older version or an unconditional "not
// modified" one.
type racing struct {
	*memStore

	// before runs once, at the first read of the key, before the read.
	before func()
	// older is served once for a read of the key, with the marker and the date of its own bytes: a replica that is
	// behind.
	older         string
	olderModified time.Time
	key           string
	mu            sync.Mutex
	// keepOlder makes the replica that is behind answer every read, not one.
	keepOlder bool
	// notModified makes the first conditional read of the key answer "not modified" whatever the object is.
	notModified bool
}

func (r *racing) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if req.Key != r.key {
		return r.memStore.Get(ctx, req)
	}

	r.mu.Lock()
	before, older, modified, stale := r.before, r.older, r.olderModified, r.notModified && req.ETag != ""
	r.before = nil

	if stale {
		// the answer is "not modified": the replica that is behind answers the whole read that follows
		r.notModified = false
	} else if !r.keepOlder {
		r.older = ""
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

		return objectstore.Object{
			Bytes: body, ETag: tag, Marker: tag + "/" + strconv.Itoa(len(body)), Modified: modified,
		}, nil
	}

	return r.memStore.Get(ctx, req)
}

// lag arms the replica that is behind: the next read of the key returns these bytes, dated at modified. With keep it
// answers every read from then on.
func (r *racing) lag(body string, modified time.Time, keep bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.older, r.olderModified, r.keepOlder = body, modified, keep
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

// date is a modification time of the store, in seconds.
func date(seconds int64) time.Time { return time.Unix(1_000_000+seconds, 0).UTC() }

// A flag file is stored under the marker of the bytes that were read, not under the marker of the listing: the bytes
// of an object that the listing named are not always the bytes that the read returns (issue 322). A read that is not
// the object the listing named never takes the place of newer bytes: the consumer never goes back.
func TestSource_Poll_MarkerOfTheBodyRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// held is the date of the object when the first pass reads it; zero for a store that gives no date.
		held time.Time
		// build makes the store of the pass; between changes the store after the first pass.
		build   func(store *memStore) *racing
		between func(store *memStore, racer *racing)
		// wantSeen is the content of the flag file as the consumer was given it, in order, over three passes.
		wantSeen []string
		// wantDisagreements is the reads that did not carry the marker of their listing.
		wantDisagreements uint64
	}{
		{
			name: "the read returns an older version than the listing named",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, older: flagFile(1)}
			},
			wantSeen:          []string{flagFile(1), flagFile(2)},
			wantDisagreements: 1,
		},
		{
			name: "the object is written between the listing and the read, then written back",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, before: func() { store.put(fileA, flagFile(3)) }}
			},
			between:           func(store *memStore, _ *racing) { store.put(fileA, flagFile(2)) },
			wantSeen:          []string{flagFile(3), flagFile(2)},
			wantDisagreements: 1,
		},
		{
			name: "a not modified answer from a replica that is behind",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, notModified: true}
			},
			between:           func(store *memStore, _ *racing) { store.put(fileA, flagFile(5)) },
			wantSeen:          []string{flagFile(2), flagFile(5)},
			wantDisagreements: 1,
		},
		{
			name: "a replica that is behind never takes the consumer back to an older version",
			held: date(20),
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA}
			},
			between: func(store *memStore, racer *racing) {
				store.put(fileA, flagFile(3))
				store.setModified(date(30))
				racer.lag(flagFile(1), date(10), false)
			},
			wantSeen:          []string{flagFile(2), flagFile(3)},
			wantDisagreements: 1,
		},
		{
			name: "a not modified answer and then a read of a replica that is behind count one disagreement",
			held: date(20),
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA, notModified: true}
			},
			between: func(store *memStore, racer *racing) {
				store.put(fileA, flagFile(3))
				store.setModified(date(30))
				racer.lag(flagFile(1), date(10), false)
			},
			wantSeen:          []string{flagFile(2), flagFile(3)},
			wantDisagreements: 1,
		},
		{
			// the refused read leaves the cache with its problem: the date of the bytes held stays the floor
			name: "a replica that stays behind is refused on every pass, whatever the date of the listing",
			held: date(30),
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA}
			},
			between: func(store *memStore, racer *racing) {
				store.put(fileA, flagFile(3))
				store.setModified(date(10))
				racer.lag(flagFile(1), date(20), true)
			},
			wantSeen:          []string{flagFile(2)},
			wantDisagreements: 2,
		},
		{
			name: "a restore of an older file that the listing names is applied",
			held: date(20),
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA}
			},
			between: func(store *memStore, _ *racing) {
				store.put(fileA, flagFile(1))
				store.setModified(date(10))
			},
			wantSeen: []string{flagFile(2), flagFile(1)},
		},
		{
			name: "a read of another marker from a store that gives no dates is applied",
			build: func(store *memStore) *racing {
				return &racing{memStore: store, key: fileA}
			},
			between: func(store *memStore, racer *racing) {
				store.put(fileA, flagFile(3))
				racer.lag(flagFile(1), time.Time{}, false)
			},
			wantSeen:          []string{flagFile(2), flagFile(1), flagFile(3)},
			wantDisagreements: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{fileA: flagFile(2), setsPrefix + "a.yaml": setA})
			store.setModified(tt.held)
			racer := tt.build(store)

			src, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connSrc: {Store: racer, Lister: store}},
				Sources:  []polling.SourceSpec{sourceSpec()},
			})
			require.NoError(t, err)

			var seen []string

			run := func() {
				events, passErr := pass(t, src)
				require.NoError(t, passErr)

				if got := flagBytesOf(events, fileA); got != "" {
					seen = append(seen, got)
				}
			}

			run()

			if tt.between != nil {
				tt.between(store, racer)
			}

			// two more passes: the first may only learn that its bytes are not the listing's, the next holds the object
			run()
			run()

			assert.Equal(t, tt.wantSeen, seen, "what the consumer was given, in order")
			assert.Equal(
				t,
				tt.wantDisagreements,
				src.Stats().Disagreements,
				"reads of another marker than their listing",
			)
		})
	}
}
