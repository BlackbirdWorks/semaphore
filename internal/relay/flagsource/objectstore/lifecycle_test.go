package objectstore_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

const (
	closeA = "close a"
	idleA  = "idle a"
)

var (
	errCloseA = errors.New("close a failed")
	errCloseC = errors.New("close c failed")
)

// lifecycleLog records the lifecycle calls of several stores in the order they happen.
type lifecycleLog struct {
	calls []string
	mu    sync.Mutex
}

func (l *lifecycleLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.calls = append(l.calls, call)
}

func (l *lifecycleLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.calls
}

// loggedStore is a store that logs its lifecycle and fails Close with closeErr.
type loggedStore struct {
	log      *lifecycleLog
	closeErr error
	name     string
}

func (*loggedStore) Get(context.Context, objectstore.GetRequest) (objectstore.Object, error) {
	return objectstore.Object{}, objectstore.ErrNotFound
}

func (s *loggedStore) Close(context.Context) error {
	s.log.add("close " + s.name)

	return s.closeErr
}

func (s *loggedStore) CloseIdleConnections() { s.log.add("idle " + s.name) }

// idleOnlyStore has nothing to release but the idle connections: it embeds the default for Close.
type idleOnlyStore struct {
	objectstore.NoLifecycle

	log *lifecycleLog
}

func (*idleOnlyStore) Get(context.Context, objectstore.GetRequest) (objectstore.Object, error) {
	return objectstore.Object{}, objectstore.ErrNotFound
}

func (s *idleOnlyStore) CloseIdleConnections() { s.log.add("idle only") }

// bareStore embeds the whole default.
type bareStore struct{ objectstore.NoLifecycle }

func (bareStore) Get(context.Context, objectstore.GetRequest) (objectstore.Object, error) {
	return objectstore.Object{}, objectstore.ErrNotFound
}

var (
	_ objectstore.ObjectStore = (*loggedStore)(nil)
	_ objectstore.ObjectStore = (*idleOnlyStore)(nil)
	_ objectstore.ObjectStore = bareStore{}
)

func TestReleaseStores(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build      func(log *lifecycleLog) []objectstore.ObjectStore
		name       string
		wantCalls  []string
		wantErrors []error
	}{
		{
			name:      "no store: nothing happens",
			build:     func(*lifecycleLog) []objectstore.ObjectStore { return nil },
			wantCalls: nil,
		},
		{
			name: "every idle pool first, then every client, each once, in the given order",
			build: func(log *lifecycleLog) []objectstore.ObjectStore {
				return []objectstore.ObjectStore{
					&loggedStore{name: "a", log: log}, &loggedStore{name: "b", log: log},
				}
			},
			wantCalls: []string{idleA, "idle b", closeA, "close b"},
		},
		{
			name: "a store with the default lifecycle does nothing and one with an idle pool only closes it",
			build: func(log *lifecycleLog) []objectstore.ObjectStore {
				return []objectstore.ObjectStore{bareStore{}, &idleOnlyStore{log: log}}
			},
			wantCalls: []string{"idle only"},
		},
		{
			name: "a failing Close is reported and does not stop the others",
			build: func(log *lifecycleLog) []objectstore.ObjectStore {
				return []objectstore.ObjectStore{
					&loggedStore{name: "a", log: log, closeErr: errCloseA},
					&loggedStore{name: "b", log: log},
					&loggedStore{name: "c", log: log, closeErr: errCloseC},
				}
			},
			wantCalls:  []string{idleA, "idle b", "idle c", closeA, "close b", "close c"},
			wantErrors: []error{errCloseA, errCloseC},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := &lifecycleLog{}

			var gotErrors []error

			objectstore.ReleaseStores(
				t.Context(),
				tt.build(log),
				func(err error) { gotErrors = append(gotErrors, err) },
			)

			assert.Equal(t, tt.wantCalls, log.take())
			assert.Equal(t, tt.wantErrors, gotErrors)
		})
	}
}

func TestReleaseStores_NilReporter(t *testing.T) {
	t.Parallel()

	log := &lifecycleLog{}
	stores := []objectstore.ObjectStore{&loggedStore{name: "a", log: log, closeErr: errCloseA}}

	require.NotPanics(t, func() { objectstore.ReleaseStores(t.Context(), stores, nil) })
	assert.Equal(t, []string{idleA, closeA}, log.take())
}

func TestNoLifecycle(t *testing.T) {
	t.Parallel()

	var lifecycle objectstore.NoLifecycle

	require.NoError(t, lifecycle.Close(context.Background()))
	assert.NotPanics(t, lifecycle.CloseIdleConnections)
}
