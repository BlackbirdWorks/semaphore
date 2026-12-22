package flagdata_test

import (
	"context"
	"maps"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const (
	revokeKey1 = "key-k1"
	revokeKey2 = "key-k2"
	revokeKeyB = "key-kb"
	setAFile   = dirSets + "a.yaml"
	setBFile   = dirSets + "b.yaml"
	flagAFile  = "flags/a.yaml"
	flagBFile  = "flags/b.yaml"
)

type revokedKeysCase struct {
	name        string
	mutate      func(store *heldStore)
	wantRunning map[string]string
	wantRestart map[string]string
	wantRefused []string
	rateLimited bool
}

// TestConsumer_CacheDirRevokedKeysNeverRestored reproduces all seven scenarios from Issue #838 while a second
// connection has never been read (Ready == false) and verifies that a restart from the persisted cache directory with
// both sources down never restores a key the running consumer refuses.
func TestConsumer_CacheDirRevokedKeysNeverRestored(t *testing.T) {
	t.Parallel()

	initialFiles := map[string]string{
		setAFile:  "name: a\napiKeys: [" + revokeKey1 + "]\nflags:\n  - {key: " + flagAFile + "}\n",
		flagAFile: flagFile(1),
		setBFile:  "name: b\napiKeys: [" + revokeKeyB + "]\nflags:\n  - {key: " + flagBFile + "}\n",
		flagBFile: flagFile(2),
	}

	tests := []revokedKeysCase{
		{
			name: "key K1 changed to K2",
			mutate: func(store *heldStore) {
				store.put(setAFile, "name: a\napiKeys: ["+revokeKey2+"]\nflags:\n  - {key: "+flagAFile+"}\n")
			},
			wantRunning: map[string]string{revokeKey2: "a", revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKey2: "a", revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "key K1 changed to K2 with held flag file",
			mutate: func(store *heldStore) {
				store.put(setAFile, "name: a\napiKeys: ["+revokeKey2+"]\nflags:\n  - {key: "+flagAFile+"}\n")
				store.put(flagAFile, "f: [broken")
			},
			wantRunning: map[string]string{revokeKey2: "a", revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKey2: "a", revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "key K1 changed to K2 under request-limit cut",
			mutate: func(store *heldStore) {
				store.put(setAFile, "name: a\napiKeys: ["+revokeKey2+"]\nflags:\n  - {key: "+flagAFile+"}\n")
			},
			rateLimited: true,
			wantRunning: map[string]string{revokeKey2: "a", revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKey2: "a", revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "set becomes public",
			mutate: func(store *heldStore) {
				store.put(setAFile, "name: a\npublic: true\nflags:\n  - {key: "+flagAFile+"}\n")
			},
			wantRunning: map[string]string{revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "new key list also takes the key of set b",
			mutate: func(store *heldStore) {
				store.put(
					setBFile,
					"name: b\napiKeys: ["+revokeKeyB+", "+revokeKey1+"]\nflags:\n  - {key: "+flagBFile+"}\n",
				)
			},
			wantRunning: map[string]string{revokeKey1: "a"},
			wantRestart: map[string]string{revokeKey1: "a"},
			wantRefused: []string{revokeKeyB},
		},
		{
			name: "set file removed",
			mutate: func(store *heldStore) {
				store.remove(setAFile)
			},
			wantRunning: map[string]string{revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "set renamed and K1 changed to K2",
			mutate: func(store *heldStore) {
				store.put(setAFile, "name: a-renamed\napiKeys: ["+revokeKey2+"]\nflags:\n  - {key: "+flagAFile+"}\n")
			},
			wantRunning: map[string]string{revokeKey2: "a-renamed", revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKey2: "a-renamed", revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "new key list is not valid (empty key)",
			mutate: func(store *heldStore) {
				store.put(setAFile, "name: a\napiKeys: [\"\"]\nflags:\n  - {key: "+flagAFile+"}\n")
			},
			wantRunning: map[string]string{revokeKeyB: "b"},
			wantRestart: map[string]string{revokeKeyB: "b"},
			wantRefused: []string{revokeKey1},
		},
		{
			name: "set b takes the key of a and is refused",
			mutate: func(store *heldStore) {
				store.put(setBFile, "name: b\napiKeys: ["+revokeKey1+"]\nflags:\n  - {key: "+flagBFile+"}\n")
			},
			wantRunning: map[string]string{revokeKey1: "a"},
			wantRestart: map[string]string{revokeKey1: "a"},
			wantRefused: []string{revokeKeyB},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runRevokedKeysCase(t, initialFiles, tt)
		})
	}
}

func runRevokedKeysCase(t *testing.T, initialFiles map[string]string, tt revokedKeysCase) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		// Step 1: initial run with connA only saves K1 and Kb.
		first := startUp(
			t,
			map[string]*heldStore{connA: newHeldStore(initialFiles)},
			[]polling.SourceSpec{placeOf(connA, dirSets)},
		)
		require.Equal(t, 1, first.writtenCount())
		saved := restoredOf(first.written[0])

		first.stop()

		// Step 2: add unreadable connB so Ready stays false and connB stays in neverRead.
		storeA := newHeldStore(initialFiles)
		storeB := newHeldStore(nil)
		storeB.down.Store(true)

		var (
			second  *startRig
			clkNano atomic.Int64
		)

		if tt.rateLimited {
			clkNano.Store(time.Now().UnixNano())

			second = startUpRateLimited(
				t,
				storeA,
				storeB,
				specs,
				saved,
				func() time.Time { return time.Unix(0, clkNano.Load()).UTC() },
			)
		} else {
			second = startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs, saved)
		}

		require.False(t, second.cons.Status().Ready)
		require.Equal(t, map[string]string{revokeKey1: "a", revokeKeyB: "b"}, keyOwners(t, second.rec))

		// Step 3: apply the mutation to connA and advance polls until the running consumer reflects it.
		tt.mutate(storeA)

		for range 12 {
			if tt.rateLimited {
				clkNano.Add(int64(time.Second))
			}

			time.Sleep(24 * time.Hour)
			synctest.Wait()

			if maps.Equal(tt.wantRunning, keyOwners(t, second.rec)) {
				break
			}
		}

		assert.False(t, second.cons.Status().Ready, "connB was never read")
		assert.Equal(t, tt.wantRunning, keyOwners(t, second.rec))

		for _, refused := range tt.wantRefused {
			assert.NotContains(t, keyOwners(t, second.rec), refused)
		}

		// Capture the latest persisted generation before stopping.
		require.Positive(t, second.writtenCount(), "change must be persisted while connB is unread")
		latest := restoredOf(second.written[second.writtenCount()-1])

		second.stop()

		// Step 4: make connA unreadable too and restart from the saved copy.
		downA := newHeldStore(nil)
		downA.down.Store(true)

		downB := newHeldStore(nil)
		downB.down.Store(true)

		third := startUp(t, map[string]*heldStore{connA: downA, connB: downB}, specs, latest)
		assert.Equal(t, tt.wantRestart, keyOwners(t, third.rec))

		for _, refused := range tt.wantRefused {
			assert.NotContains(t, keyOwners(t, third.rec), refused)
		}

		third.stop()
	})
}

func startUpRateLimited(
	t *testing.T,
	storeA, storeB *heldStore,
	specs []polling.SourceSpec,
	restored *flagdata.Restored,
	now func() time.Time,
) *startRig {
	t.Helper()

	limA, listerA := ratelimit.Wrap(connA, 2, storeA, storeA, now)
	deadline := time.Now().Add(startBound)

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connA: {Store: limA, Lister: listerA},
			connB: {Store: storeB, Lister: storeB},
		},
		Sources:       specs,
		Concurrency:   1,
		DisableJitter: true,
		PollInterval:  24 * time.Hour,
		StartDeadline: deadline,
		Now:           now,
	})
	require.NoError(t, err)

	expected := make([]flagsource.Scope, 0, len(specs))
	for _, spec := range specs {
		expected = append(expected, scopeOfPlace(spec))
	}

	logs := &syncLogs{}
	rec := &recorder{}
	rig := &startRig{}
	cons := flagdata.New(&flagdata.Config{
		Applier:       rec,
		Expected:      expected,
		StartDeadline: deadline,
		OnGeneration: func(gen *flagdata.Generation) {
			rig.wmu.Lock()
			defer rig.wmu.Unlock()

			rig.written = append(rig.written, gen)
		},
	})
	cons.Seed(restored)

	ctx, cancel := context.WithCancel(t.Context())
	rig.src, rig.cons, rig.rec, rig.logs, rig.cancel = src, cons, rec, logs, cancel
	events := make(chan flagsource.Event)

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	rig.wg.Go(func() { _ = cons.Run(ctx, events) })
	//nolint:errcheck // test checks concurrency or faults; return error not under test
	rig.wg.Go(func() { _ = src.Run(ctx, events) })
	synctest.Wait()

	return rig
}

func TestConsumer_OnRetrySave(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		panicOnce bool
		failPass  bool
		wantCalls int64
	}{
		{name: "called on unchanged pass", wantCalls: 1},
		{name: "panic inside OnRetrySave is recovered", panicOnce: true, wantCalls: 2},
		{name: "called when generation assembly fails", failPass: true, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int64

			cfg := &flagdata.Config{
				Applier: &recorder{},
				Now:     newFakeClock().Now,
				OnRetrySave: func() {
					if calls.Add(1) == 1 && tt.panicOnce {
						panic("retry panicked")
					}
				},
			}
			if tt.failPass {
				cfg.MaxObjects = 2
			}

			cons := flagdata.New(cfg)
			feed := func(events ...flagsource.Event) {
				for i := range events {
					cons.Handle(t.Context(), &events[i])
				}
			}

			setA := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
			feed(setA, pass(setOne))
			assert.Zero(t, calls.Load(), "changed pass saves directly rather than retrying")

			if tt.failPass {
				setB := setEvent(
					setTwo,
					"apiKeys: [k2]\nflags:\n  - {key: flags/b.yaml}\n",
					map[string]string{fileB: flagFile(2)},
				)
				feed(setA, setB, pass(setOne, setTwo))
				assert.Equal(t, int64(1), calls.Load())

				return
			}

			feed(pass(setOne))

			if tt.panicOnce {
				feed(pass(setOne))
			}

			assert.Equal(t, tt.wantCalls, calls.Load())
		})
	}
}
