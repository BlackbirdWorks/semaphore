package readertest

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
)

// bound is how long a round may take before a case fails. It is a failure bound, never a pause.
const (
	bound      = 10 * time.Second
	tickBuffer = 1024
)

// The names of the connection, the channel and the key prefixes of the manifests of the suite.
const (
	connection    = "control"
	channel       = "stable"
	manifestsPath = "control/manifests/"
	objectsPath   = "control/"
)

// TB is what the cases need of a test: a [*testing.T] is one; [Check] gives the cases a recording one, so that a
// test can prove that the suite fails a broken store.
type TB interface {
	require.TestingT
	Helper()
}

// Fixture is one store under test with its backend.
type Fixture = storetest.Fixture

// doc is one source object of a test manifest.
type doc struct {
	name    string
	kind    string
	format  string
	content string
}

// entry is the manifest entry of the document, at the content-addressed key of the publisher.
func (d doc) entry(t TB) controlplane.ManifestObject {
	t.Helper()

	sum := controlplane.ChecksumOf([]byte(d.content))
	key, err := controlplane.ObjectKey(sum, d.format)
	require.NoError(t, err)

	return controlplane.ManifestObject{
		Name: d.name, Kind: d.kind, Connection: connection, Key: objectsPath + key, Format: d.format,
		Checksum: sum, Size: int64(len(d.content)),
	}
}

// state is what a snapshot says about the document when it is read as published.
func (d doc) state(t TB) manifestreader.ObjectState {
	t.Helper()

	entry := d.entry(t)

	return manifestreader.ObjectState{
		Kind: d.kind, Format: d.format, Checksum: entry.Checksum, State: manifestreader.StateOK,
		Bytes: []byte(d.content), Origin: manifestreader.OriginOf(&entry),
	}
}

// call is one request the reader made to the store.
type call struct {
	Key  string
	ETag string
}

// recording is the store of the reader: it logs the requests and remembers the last ETag each key answered with.
type recording struct {
	inner manifestreader.ObjectStore
	held  map[string]string
	calls []call
	mu    sync.Mutex
}

func (r *recording) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	r.mu.Lock()
	r.calls = append(r.calls, call{Key: req.Key, ETag: req.ETag})
	r.mu.Unlock()

	obj, err := r.inner.Get(ctx, req)
	if err != nil {
		return obj, fmt.Errorf("readertest: %w", err)
	}

	if obj.ETag != "" {
		r.mu.Lock()
		r.held[req.Key] = obj.ETag
		r.mu.Unlock()
	}

	return obj, nil
}

// Close forwards to the store it wraps.
func (r *recording) Close() error {
	err := r.inner.Close()
	if err != nil {
		return fmt.Errorf("readertest: %w", err)
	}

	return nil
}

// CloseIdleConnections forwards to the store it wraps.
func (r *recording) CloseIdleConnections() { r.inner.CloseIdleConnections() }

func (r *recording) take() []call {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := r.calls
	r.calls = nil

	return out
}

func (r *recording) etag(key string) string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.held[key]
}

// scheduler is driven by the case: Wait blocks until the case ticks it.
type scheduler struct {
	entered chan struct{}
	release chan struct{}
}

func (s *scheduler) Wait(ctx context.Context, _ time.Duration) error {
	s.entered <- struct{}{}

	select {
	case <-ctx.Done():
		return fmt.Errorf("readertest: wait: %w", ctx.Err())
	case <-s.release:
		return nil
	}
}

// env is a reader of one manifest, running on the store under test.
type env struct {
	t        TB
	fixture  Fixture
	store    *recording
	sched    *scheduler
	reader   *manifestreader.Reader
	cancel   context.CancelFunc
	done     chan error
	key      string
	revision uint64
}

// start runs a reader on the manifest called id and waits for its first round to end. The case stops it with stop.
func start(t TB, fixture Fixture, id string) *env {
	t.Helper()

	store := &recording{inner: fixture.Store, held: map[string]string{}}
	sched := &scheduler{entered: make(chan struct{}, tickBuffer), release: make(chan struct{})}
	key := manifestsPath + id + ".yaml"

	reader, err := manifestreader.New(store, &manifestreader.Config{
		ManifestKey: key, Connection: connection, Channel: channel, DisableJitter: true, DisableFetchSpread: true,
	}, manifestreader.WithScheduler(sched), manifestreader.WithJitter(func() float64 { return 0 }))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	run := &env{
		t:       t,
		fixture: fixture,
		store:   store,
		sched:   sched,
		reader:  reader,
		cancel:  cancel,
		done:    make(chan error, 1),
		key:     key,
	}

	go func() { run.done <- reader.Run(ctx) }()

	run.settle()
	store.take() // the first round found no manifest: its request is not a case's business

	return run
}

// stop ends the reader and waits for Run to return.
func (e *env) stop() {
	e.cancel()

	select {
	case err := <-e.done:
		require.NoError(e.t, err, "the reader stops with the end of its context")
	case <-time.After(bound):
		assert.Fail(e.t, "the reader did not return after its context ended")
	}
}

// settle waits until the reader has ended a round and waits for the next tick.
func (e *env) settle() {
	e.t.Helper()

	select {
	case <-e.sched.entered:
	case <-time.After(bound):
		require.FailNow(e.t, "the reader did not end its round")
	}
}

// round ticks the reader once and returns the requests of the round.
func (e *env) round() []call {
	e.t.Helper()

	select {
	case e.sched.release <- struct{}{}:
	case <-time.After(bound):
		require.FailNow(e.t, "the reader is not waiting for a tick")
	}

	e.settle()

	return e.store.take()
}

// snapshot returns the snapshot a round published, or nil. The revision is checked to grow and then cleared, so
// that a snapshot compares with the one the case expects.
func (e *env) snapshot() *manifestreader.Snapshot {
	e.t.Helper()

	select {
	case snap := <-e.reader.Snapshots():
		require.Greater(e.t, snap.Revision, e.revision, "the revision of a snapshot is above the one before")

		e.revision = snap.Revision
		snap.Revision = 0

		return snap
	default:
		return nil
	}
}

func (e *env) status() manifestreader.Status { return e.reader.Status() }

// publish writes the objects and then the manifest, in the order of a publisher.
func (e *env) publish(generation uint64, docs ...doc) {
	e.t.Helper()

	for i := range docs {
		require.NoError(e.t, e.fixture.Backend.Put(docs[i].entry(e.t).Key, []byte(docs[i].content)))
	}

	require.NoError(e.t, e.fixture.Backend.Put(e.key, e.manifest(generation, docs...)))
}

func (e *env) manifest(generation uint64, docs ...doc) []byte {
	e.t.Helper()

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: channel,
		Generation: generation, Objects: make([]controlplane.ManifestObject, 0, len(docs)),
	}

	for i := range docs {
		manifest.Objects = append(manifest.Objects, docs[i].entry(e.t))
	}

	data, err := controlplane.MarshalManifest(manifest)
	require.NoError(e.t, err)

	return data
}

// snapOf is the snapshot the reader holds for the generation and the objects.
func snapOf(generation uint64, objects map[string]manifestreader.ObjectState) *manifestreader.Snapshot {
	return &manifestreader.Snapshot{Objects: objects, Channel: channel, Generation: generation}
}
