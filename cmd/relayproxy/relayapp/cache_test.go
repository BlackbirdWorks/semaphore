package relayapp_test

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

var errDiskGone = errors.New("the disk is gone")

// brokenFS is a cache directory file system whose writes never finish: every rename fails. The second open is the
// one of the write that follows a failed write, so it tells that the status of the first failure is recorded.
type brokenFS struct {
	statedir.FS

	reopened chan struct{}
	opens    int
	mu       sync.Mutex
}

type brokenRoot struct{ statedir.Root }

//nolint:ireturn // implements the FS seam, which returns an interface
func (b *brokenFS) Open(dir string) (statedir.Root, error) {
	root, err := b.FS.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}

	b.mu.Lock()
	b.opens++

	if b.opens == 2 {
		close(b.reopened)
	}

	b.mu.Unlock()

	return &brokenRoot{Root: root}, nil
}

func (*brokenRoot) Rename(string, string) error { return errDiskGone }

// The write of the cache directory is off the path of the swap: with the disk held in the middle of a write, the next
// generations are applied and served all the same.
func TestRunAppliesGenerationsWhileTheStateWriteIsHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// published are the values of the generations published while the write is held, in order
		published       []int
		wantStatus      int
		wantValue       float64
		wantGenerations int
	}{
		{name: "one generation", published: []int{5}, wantStatus: http.StatusOK, wantValue: 5, wantGenerations: 1},
		{
			name: "two generations, the last one is served", published: []int{5, 6}, wantStatus: http.StatusOK,
			wantValue: 6, wantGenerations: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			held := &heldFS{
				FS: statedir.NewOSFS(), entered: make(chan struct{}), release: make(chan struct{}),
				closed: make(chan struct{}),
			}
			rig := startRelay(t, &rigOptions{
				stateFS: held, flags: []string{"--cache-dir=" + filepath.Join(t.TempDir(), "state")},
			})

			// registered after the rig: it runs first, the held write ends and the writer is joined before the
			// directory goes
			t.Cleanup(func() {
				close(held.release)

				select {
				case <-held.closed:
				case <-time.After(waitBound):
					assert.Fail(t, "the state writer was not joined")
				}
			})

			rig.awaitGeneration(1)

			select {
			case <-held.entered:
			case <-time.After(waitBound):
				require.FailNow(t, "no state write started", rig.stderr.String())
			}

			// the disk does not answer: the next generations are still applied, and served
			for index, value := range tt.published {
				rig.store.publish(value)

				if index == 0 {
					rig.poll()
				} else {
					rig.pollNext(rig.store.gen)
				}
			}

			assert.Len(t, tt.published, tt.wantGenerations)

			status, value := rig.evaluate(tenantKey)
			assert.Equal(t, tt.wantStatus, status)
			assert.InDelta(t, tt.wantValue, value, 0, "the last generation published while the write is held is served")
		})
	}
}

// A cache directory that cannot be written never stops the relay: it serves, the failure is counted and /info says it.
func TestRunServesWhenTheCacheDirectoryCannotBeWritten(t *testing.T) {
	t.Parallel()

	broken := &brokenFS{FS: statedir.NewOSFS(), reopened: make(chan struct{})}
	rig := startRelay(t, &rigOptions{
		stateFS: broken, extra: "auth:\n  adminKeys: [" + adminKey + "]\n",
		flags: []string{"--cache-dir=" + filepath.Join(t.TempDir(), "state")},
	})
	rig.awaitGeneration(1)

	// the next applied generation makes the writer try again, after it recorded the failure of the first
	rig.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAMLOf(publicFlag, 7),
	})
	rig.poll()

	select {
	case <-broken.reopened:
	case <-time.After(waitBound):
		require.FailNow(t, "the state writer did not try the next write", rig.stderr.String())
	}

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status, "the relay serves")
	assert.InDelta(t, 1, value, 0)

	status, body := get(t, rig.opsURL+infoPath, http.Header{headerAccept: {mimeJSON}})
	require.Equal(t, http.StatusOK, status, body)

	var info struct {
		Config struct {
			State model.StateInfo `json:"state"`
		} `json:"config"`
	}

	require.NoError(t, json.Unmarshal([]byte(body), &info, jsonkit.Lenient()))
	assert.True(t, info.Config.State.Enabled)
	assert.Equal(t, statedir.ReasonIO, info.Config.State.LastSaveError)
	assert.GreaterOrEqual(t, info.Config.State.SaveErrors, uint64(1))

	_, metrics := get(t, rig.opsURL+"/metrics", nil)
	assert.Regexp(t, `semaphore_flagsource_state_saves_total\{result="error"\} [1-9]`, metrics)
}

// The cache directory holds what the relay served. After a restart with the store down, the relay serves the last
// generation, with its values.
func TestRunRestartsOnTheLastAppliedGenerationWhenTheStoreIsDown(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "state")
	first := startRelay(t, &rigOptions{inProcess: true,
		extra: "auth:\n  adminKeys: [" + adminKey + "]\n", flags: []string{"--cache-dir=" + cacheDir},
	})
	first.awaitGeneration(1)

	// generation 2: the flag pub is public with the value 7
	first.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAMLOf(publicFlag, 7),
	})
	first.poll()

	first.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, first.awaitTimeout())
	assert.Equal(t, 0, first.awaitCode(), "the relay stopped after it wrote the state")

	takeDown(t, first.store)

	second := startRelay(t, &rigOptions{inProcess: true,
		extra:      "auth:\n  adminKeys: [" + adminKey + "]\n",
		shareStore: first.store,
		flags:      []string{"--cache-dir=" + cacheDir},
	})
	second.awaitRound(func(flagruntime.RoundResult) bool { return true })

	status, body := doRequest(t, http.MethodPost, second.url+"/v1/feature/pub/eval", evalBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`, "the public flag of the last generation, with its value")

	status, value := second.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0, "the flag of the flag set with a key")
}

// A flag file that fails validation keeps the flag set on its last good version in the running relay. The cache
// directory holds that version, not the bytes of the refused file: a restart serves what the relay served.
func TestRunRestartsOnTheContentTheRuntimeHeld(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "state")
	first := startRelay(t, &rigOptions{inProcess: true, flags: []string{"--cache-dir=" + cacheDir}})
	first.awaitGeneration(1)

	// generation 2: the public flag pub is 7
	first.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAMLOf(publicFlag, 7),
	})
	first.poll()

	// the file of pub is rewritten with a variation that does not exist: it is refused as a whole, and the flag set keeps
	// serving the version of generation 2
	first.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: "pub:\n  variations:\n    v: 8\n  defaultRule:\n    variation: nope\n",
	})
	first.tickRound()

	status, body := doRequest(t, http.MethodPost, first.url+"/v1/feature/pub/eval", evalBody, jsonHeader())
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, `"value":7`, "the running relay serves the version it holds")

	first.cancel()
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, first.awaitTimeout())
	assert.Equal(t, 0, first.awaitCode())

	takeDown(t, first.store)

	second := startRelay(
		t,
		&rigOptions{inProcess: true, shareStore: first.store, flags: []string{"--cache-dir=" + cacheDir}},
	)
	second.awaitRound(func(flagruntime.RoundResult) bool { return true })

	status, body = doRequest(t, http.MethodPost, second.url+"/v1/feature/pub/eval", evalBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`, "the restart serves what the relay served, not the bytes of the refused file")

	status, value := second.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)
}

// tickRound lets the reader poll once and waits for the end of the round, whether or not it makes a generation.
func (r *relayRig) tickRound() {
	r.store.t.Helper()

	for idx, step := range []func() bool{
		func() bool { return send(r.sched.release) },
		func() bool { return recv(r.sched.entered) },
	} {
		if !step() {
			require.FailNow(r.store.t, "the reader did not take its round", "step %d", idx)
		}
	}
}

// awaitPassesHandled waits until the flag data has handled the end of every pass that the reader ended, warnings
// included: /info counts both (flagSources.passes and flagSources.passesSeen). tickRound only waits for the reader,
// and the flag data works on its own goroutine, so a test that reads what the flag data logged waits here first.
func (r *relayRig) awaitPassesHandled(apiKey string) {
	r.store.t.Helper()

	handled := func() bool {
		status, body := get(r.store.t, r.opsURL+infoPath, http.Header{headerAPIKey: {apiKey}})
		if status != http.StatusOK {
			return false
		}

		var info struct {
			Config struct {
				FlagSources struct {
					Passes     uint64 `json:"passes"`
					PassesSeen uint64 `json:"passesSeen"`
				} `json:"flagSources"`
			} `json:"config"`
		}

		if json.Unmarshal([]byte(body), &info, jsonkit.Lenient()) != nil {
			return false
		}

		sources := info.Config.FlagSources

		return sources.Passes > 0 && sources.PassesSeen >= sources.Passes
	}

	require.Eventually(
		r.store.t, handled, waitBound, time.Millisecond, "the flag data did not handle the end of the pass",
	)
}

func recv(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	case <-time.After(waitBound):
		return false
	}
}

func send(ch chan struct{}) bool {
	select {
	case ch <- struct{}{}:
		return true
	case <-time.After(waitBound):
		return false
	}
}

// takeDown makes the directory of the store unreadable, as a store that is down: every listing fails. An empty store
// is not a store that is down, its first pass is an empty generation that replaces the restored one.
func takeDown(t *testing.T, held *store) {
	t.Helper()

	if os.Geteuid() == 0 {
		t.Skip("a store directory that can not be read needs a user without the right to read it")
	}

	require.NoError(t, os.Chmod(held.dir, 0o000))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = os.Chmod(held.dir, 0o750) })
}
