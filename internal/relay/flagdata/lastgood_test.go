package flagdata_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/filestore"
)

const (
	pathA = "sets/a.yaml"
	pathB = "sets/b.yaml"
)

const (
	stateGood fileState = iota
	stateStub
	stateTypo
	stateGone
	stateCount
)

const (
	flagsDir = "flags"
	fsSet    = "flagsets/one.yaml"
	fsFlag   = "flags/a.yaml"
)

// state of one flag set file in a random history.
type fileState int

// prng is a small generator, so a history is the same on every run.
type prng uint64

type fileSpec struct {
	key   string
	name  string
	keys  []string
	rank  int
	state fileState
}

// tearingStore changes the file between the two reads of a pass, as a writer that is still writing does.
type tearingStore struct {
	objectstore.ObjectStore

	root string
	arm  atomic.Bool
}

// configMapMount lays a directory out as kubelet lays out a ConfigMap volume: the files live in a versioned directory,
// ..data is a link to it, and each top-level name is a link through ..data. A new version is a new directory, a new
// link renamed over ..data, and the old directory removed.
type configMapMount struct {
	root    string
	current string
}

// setBody is a flag set file that names one flag file.
func setBody(name string, keys []string) string {
	return "name: " + name + "\napiKeys: [" + strings.Join(
		keys,
		", ",
	) + "]\nflags:\n  - {key: flags/" + name + ".yaml}\n"
}

// goodSet is a flag set file whose flag file is fine.
func goodSet(rank int, key, name string, keys []string, value int) flagsource.Event {
	event := setEvent(key, setBody(name, keys), map[string]string{"flags/" + name + ".yaml": flagFile(value)})
	event.Rank = rank

	return event
}

// stubSet is a flag set file that was read, whose flag file is missing.
func stubSet(rank int, key, name string, keys []string) flagsource.Event {
	return flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref(key), Rank: rank, Reason: flagsource.ReasonNotFound,
		Detail: "flag file: not-found", Bytes: []byte(setBody(name, keys)),
	}
}

// typoSet is a flag set file that does not parse: it claims nothing.
func typoSet(rank int, key string) flagsource.Event {
	event := setEvent(key, "apiKeys: [k1\n  broken: {\n", nil)
	event.Rank = rank

	return event
}

// keyOwners maps each API key that the last generation serves to the name of the flag set that serves it.
func keyOwners(t *testing.T, rec *recorder) map[string]string {
	t.Helper()

	out := map[string]string{}

	for name, keys := range owners(t, rec) {
		for _, key := range keys {
			out[key] = name
		}
	}

	return out
}

// statusOf is the status of a consumer, by pointer as the helpers take it.
func statusOf(cons *flagdata.Consumer) *flagdata.Status {
	status := cons.Status()

	return &status
}

func invalidFiles(status *flagdata.Status) []string {
	out := make([]string, 0, len(status.Invalid))

	for _, p := range status.Invalid {
		out = append(out, p.File)
	}

	return out
}

// A last good version supplies content, never a claim against a current claimant: a long-running replica and a fresh
// one fed the same store state agree on the owner of every key.
func TestConsumer_LastGoodNeverDecidesOwnership(t *testing.T) {
	t.Parallel()

	reasonA := "claimed by " + connSrc + "/" + pathA

	tests := []struct {
		wantLong    map[string]string
		wantFresh   map[string]string
		name        string
		wantReason  string
		history     [][]flagsource.Event
		final       []flagsource.Event
		wantInvalid []string
	}{
		{
			name: "a later file cannot hold a key that an earlier file claims now",
			history: [][]flagsource.Event{
				{goodSet(1, pathA, "a", []string{"k1"}, 1), goodSet(2, pathB, "b", []string{"k2"}, 2)},
			},
			final: []flagsource.Event{
				stubSet(1, pathA, "a", []string{"k2"}), goodSet(2, pathB, "b", []string{"k2"}, 2),
			},
			wantLong:    map[string]string{"k2": "a"},
			wantFresh:   map[string]string{},
			wantInvalid: []string{connSrc + "/" + pathA, connSrc + "/" + pathB},
			wantReason:  reasonA,
		},
		{
			name: "a key that an earlier file dropped is free at once",
			history: [][]flagsource.Event{
				{goodSet(1, pathA, "a", []string{"k1"}, 1)},
			},
			final: []flagsource.Event{
				stubSet(1, pathA, "a", []string{"k2"}), goodSet(2, pathB, "b", []string{"k1"}, 2),
			},
			wantLong:    map[string]string{"k2": "a", "k1": "b"},
			wantFresh:   map[string]string{"k1": "b"},
			wantInvalid: []string{connSrc + "/" + pathA},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			long, fresh := newRig(t), newRig(t)
			present := []string{pathA, pathB}

			for _, batch := range tt.history {
				long.feed(batch...)
				long.feed(pass(present...))
			}

			long.feed(tt.final...)
			long.feed(pass(present...))
			fresh.feed(tt.final...)
			fresh.feed(pass(present...))

			assert.Equal(t, tt.wantLong, keyOwners(t, long.rec))
			assert.Equal(t, tt.wantFresh, keyOwners(t, fresh.rec))

			for _, rig := range []*rig{long, fresh} {
				status := statusOf(rig.cons)
				assert.ElementsMatch(t, tt.wantInvalid, invalidFiles(status))

				if tt.wantReason != "" {
					assert.Contains(t, invalid(t, status, pathB).Reason, tt.wantReason)
				}
			}
		})
	}
}

// A file whose flag files break after it changed its API keys serves its last good flags under its new keys, and the
// key it dropped is free at once.
func TestConsumer_LastGoodContentGoesUnderTheNewKeys(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	present := []string{pathA, pathB}

	rig.feed(goodSet(1, pathA, "a", []string{"k1"}, 1), pass(present...))
	require.Equal(t, map[string]string{"k1": "a"}, keyOwners(t, rig.rec))

	rig.feed(stubSet(1, pathA, "a", []string{"k7", "k8"}), goodSet(2, pathB, "b", []string{"k1"}, 2), pass(present...))

	assert.Equal(t, map[string][]string{"a": {"k7", "k8"}, "b": {"k1"}}, owners(t, rig.rec))

	problem := invalid(t, statusOf(rig.cons), pathA)
	assert.True(t, problem.KeptPrevious, "the flags of the last good version are served")

	last := rig.rec.all()[len(rig.rec.all())-1]
	flags := 0

	for _, obj := range last.Objects {
		if obj.Kind == flagspec.KindFlags {
			flags++
		}
	}

	assert.Equal(t, 2, flags, "the flags of a and of b are in the generation")
}

// A flag set file with a typo keeps serving its last good version while nobody else claims its keys. When another file
// claims one of them, that file gets it on every replica.
func TestConsumer_TypoKeepsLastGoodUntilClaimed(t *testing.T) {
	t.Parallel()

	long, fresh := newRig(t), newRig(t)
	present := []string{pathA, pathB}

	long.feed(goodSet(1, pathA, "a", []string{"k1"}, 1), pass(present...))
	long.feed(typoSet(1, pathA), pass(present...))

	assert.Equal(t, map[string]string{"k1": "a"}, keyOwners(t, long.rec), "the typo does not take the flag set down")
	assert.True(t, invalid(t, statusOf(long.cons), pathA).KeptPrevious)

	// a later file claims the key of the file with the typo
	final := []flagsource.Event{typoSet(1, pathA), goodSet(2, pathB, "b", []string{"k1"}, 2)}

	long.feed(final...)
	long.feed(pass(present...))
	fresh.feed(final...)
	fresh.feed(pass(present...))

	want := map[string]string{"k1": "b"}
	assert.Equal(t, want, keyOwners(t, long.rec))
	assert.Equal(t, want, keyOwners(t, fresh.rec))
	assert.Contains(t, invalid(t, statusOf(long.cons), pathA).Reason, "claimed by "+connSrc+"/"+pathB)
	assert.False(t, invalid(t, statusOf(long.cons), pathA).KeptPrevious)
}

func (p *prng) next(bound int) int {
	*p = *p*6364136223846793005 + 1442695040888963407

	return int(uint32(*p>>33)) % bound
}

func (f *fileSpec) event(value int) flagsource.Event {
	switch f.state {
	case stateStub:
		return stubSet(f.rank, f.key, f.name, f.keys)
	case stateTypo:
		return typoSet(f.rank, f.key)
	case stateGone:
		return gone(f.key)
	case stateGood, stateCount:
		return goodSet(f.rank, f.key, f.name, f.keys, value)
	}

	return goodSet(f.rank, f.key, f.name, f.keys, value)
}

func randomState(rnd *prng, spec *fileSpec) {
	spec.state = fileState(rnd.next(int(stateCount)))
	spec.keys = []string{fmt.Sprintf("k%d", rnd.next(4))}

	if rnd.next(2) == 0 {
		spec.keys = append(spec.keys, fmt.Sprintf("k%d", rnd.next(4)))
	}
}

// For random histories that end in the same store state, a long-running replica and a fresh one give each API key to
// the same flag set wherever both serve it, and no key goes to two flag sets. They differ only where the long-running
// replica still serves the last good version of a file that is not readable now (a flag set file with a typo).
func TestConsumer_RandomHistoriesAgreeOnOwners(t *testing.T) {
	t.Parallel()

	for seed := range 60 {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()

			rnd := prng(max(seed*7919+1, 0))
			specs := []*fileSpec{
				{key: "sets/f0.yaml", name: "f0", rank: 1}, {key: "sets/f1.yaml", name: "f1", rank: 1},
				{key: "sets/f2.yaml", name: "f2", rank: 2}, {key: "sets/f3.yaml", name: "f3", rank: 2},
			}

			long := newRig(t)

			for step := range 25 {
				spec := specs[rnd.next(len(specs))]
				randomState(&rnd, spec)
				long.feed(spec.event(step), pass(presentKeys(specs)...))
			}

			// the final state: the same events on both replicas
			fresh := newRig(t)

			for _, spec := range specs {
				if rnd.next(3) == 0 {
					randomState(&rnd, spec)
				}

				long.feed(spec.event(100))
				fresh.feed(spec.event(100))
			}

			long.feed(pass(presentKeys(specs)...))
			fresh.feed(pass(presentKeys(specs)...))

			assertOwnersAgree(t, specs, keyOwners(t, long.rec), keyOwners(t, fresh.rec))
		})
	}
}

// presentKeys returns the keys of the files that are not gone.
func presentKeys(specs []*fileSpec) []string {
	var out []string

	for _, spec := range specs {
		if spec.state != stateGone {
			out = append(out, spec.key)
		}
	}

	return out
}

// assertOwnersAgree checks that the fresh replica's owners are the long-running one's, and that the long-running
// replica serves a key alone only for a flag set whose file is a stub or has a typo.
func assertOwnersAgree(t *testing.T, specs []*fileSpec, longOwners, freshOwners map[string]string) {
	t.Helper()

	byName := map[string]*fileSpec{}

	for _, spec := range specs {
		byName[spec.name] = spec
	}

	for key, owner := range freshOwners {
		assert.Equal(t, owner, longOwners[key], "the owner of %s", key)
	}

	for key, owner := range longOwners {
		if _, ok := freshOwners[key]; !ok {
			assert.Contains(
				t,
				[]fileState{stateStub, stateTypo},
				byName[owner].state,
				"%s is served by %s only here",
				key,
				owner,
			)
		}
	}
}

// fileChain is a change source and a consumer on a directory, as the `file` connection reads it.
func fileChain(t *testing.T, root string, store objectstore.ObjectStore) *chain {
	t.Helper()

	files, err := filestore.New(root)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = files.Close(context.Background()) })

	if store == nil {
		store = files
	}

	return newChainOn(t, store, files, true, nil)
}

func writeFile(t *testing.T, root, key, body string) {
	t.Helper()

	path := filepath.Join(root, filepath.FromSlash(key))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
}

// A flag file that a writer is still writing keeps the last good version of the flag set that names it, and the other
// flag sets are not held back. The flag set is served again as soon as the writer is done.
func TestFileStore_HalfWrittenFlagFileKeepsTheLastGoodVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		partial string
	}{
		{name: "the writer stopped half way", partial: "f:\n  vari"},
		{name: "the writer has not started: an empty file", partial: ""},
		{name: "the writer wrote bytes that are no flags", partial: "f: [1, 2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			writeFile(t, root, fsFlag, flagFile(1))
			writeFile(t, root, "flags/b.yaml", flagFile(2))
			writeFile(t, root, fsSet, setNoName)
			writeFile(t, root, "flagsets/two.yaml", "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n")

			chain := fileChain(t, root, nil)
			require.NoError(t, chain.pass(t))
			require.Equal(t, 2, chain.cons.Status().FlagSets)

			generation := chain.cons.Status().Generation

			writeFile(t, root, fsFlag, tt.partial)
			require.NoError(t, chain.pass(t))

			status := chain.cons.Status()
			assert.Equal(t, 2, status.FlagSets, "the last good version is served")
			assert.Equal(t, generation, status.Generation)
			require.Len(t, status.Invalid, 1)
			assert.Contains(t, status.Invalid[0].File, "one.yaml")
			assert.True(t, status.Invalid[0].KeptPrevious)

			// the writer finishes in place
			writeFile(t, root, fsFlag, flagFile(7))
			require.NoError(t, chain.pass(t))

			status = chain.cons.Status()
			assert.Equal(t, 2, status.FlagSets)
			assert.Empty(t, status.Invalid)
			assert.Greater(t, status.Generation, generation)
		})
	}
}

// A flag file that is removed keeps the last good content of the flag set that names it.
func TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeFile(t, root, fsFlag, flagFile(1))
	writeFile(t, root, fsSet, setNoName)

	chain := fileChain(t, root, nil)
	require.NoError(t, chain.pass(t))
	require.Equal(t, 1, chain.cons.Status().FlagSets)

	require.NoError(t, os.Remove(filepath.Join(root, fsFlag)))
	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	require.Len(t, status.Invalid, 1)
	assert.True(t, status.Invalid[0].KeptPrevious)

	// a flag file that was missing is not asked for in every pass: the wait is a few passes
	writeFile(t, root, fsFlag, flagFile(2))

	for range 8 {
		require.NoError(t, chain.pass(t))

		if len(chain.cons.Status().Invalid) == 0 {
			break
		}
	}

	assert.Empty(t, chain.cons.Status().Invalid)
}

func (s *tearingStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	obj, err := s.ObjectStore.Get(ctx, req)
	if err == nil && req.Key == fsFlag && s.arm.CompareAndSwap(true, false) {
		path := filepath.Join(s.root, filepath.FromSlash(fsFlag))

		appendErr := appendTo(path, "# torn\n")
		if appendErr != nil {
			return objectstore.Object{}, appendErr
		}
	}

	if err != nil {
		return obj, fmt.Errorf("get: %w", err)
	}

	return obj, nil
}

func appendTo(path, text string) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}

	_, err = file.WriteString(text)
	closeErr := file.Close()

	if err != nil {
		return fmt.Errorf("write: %w", err)
	}

	if closeErr != nil {
		return fmt.Errorf("close: %w", closeErr)
	}

	return nil
}

// A flag file that changes while it is read twice is unreadable for that pass: the last good version stays, and the
// next pass reads the whole file.
func TestFileStore_TornReadIsUnreadableForThePass(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeFile(t, root, fsFlag, flagFile(1))
	writeFile(t, root, fsSet, setNoName)

	files, err := filestore.New(root)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = files.Close(context.Background()) })

	tear := &tearingStore{ObjectStore: files, root: root}
	chain := fileChain(t, root, tear)

	require.NoError(t, chain.pass(t))
	require.Equal(t, 1, chain.cons.Status().FlagSets)

	generation := chain.cons.Status().Generation

	writeFile(t, root, fsFlag, flagFile(5))
	tear.arm.Store(true)
	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets, "the last good version is served")
	assert.Equal(t, generation, status.Generation)
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].Reason, "changed while it was read")

	require.NoError(t, chain.pass(t))

	status = chain.cons.Status()
	assert.Empty(t, status.Invalid)
	assert.Greater(t, status.Generation, generation)
}

func (m *configMapMount) publish(t *testing.T, version string, files map[string]string) {
	t.Helper()

	dir := filepath.Join(m.root, "..v"+version)
	for key, body := range files {
		writeFile(t, dir, key, body)
	}

	require.NoError(t, os.Symlink("..v"+version, filepath.Join(m.root, "..data_tmp")))
	require.NoError(t, os.Rename(filepath.Join(m.root, "..data_tmp"), filepath.Join(m.root, "..data")))

	if m.current == "" {
		for _, top := range []string{"flagsets", flagsDir} {
			require.NoError(t, os.Symlink("..data/"+top, filepath.Join(m.root, top)))
		}
	} else {
		require.NoError(t, os.RemoveAll(filepath.Join(m.root, "..v"+m.current)))
	}

	m.current = version
}

// An atomic swap of the directory of a mounted volume is one clean pass: the new content is seen, and a swap that
// changes nothing changes nothing.
func TestFileStore_AtomicDirectorySwapOfAConfigMapMount(t *testing.T) {
	t.Parallel()

	mount := &configMapMount{root: t.TempDir()}
	mount.publish(t, "1", map[string]string{fsSet: setNoName, fsFlag: flagFile(1)})

	chain := fileChain(t, mount.root, nil)
	require.NoError(t, chain.pass(t))

	status := chain.cons.Status()
	require.Equal(t, 1, status.FlagSets)

	first := status.Generation

	// a pass over a mount that nobody touched changes nothing
	require.NoError(t, chain.pass(t))
	assert.Equal(t, first, chain.cons.Status().Generation)

	mount.publish(t, "2", map[string]string{fsSet: setNoName, fsFlag: flagFile(2)})
	require.NoError(t, chain.pass(t))

	status = chain.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	assert.Empty(t, status.Invalid)
	assert.Greater(t, status.Generation, first, "the swap is seen")

	second := status.Generation

	// a swap that changes no byte is no new generation, whatever directory the files come from
	mount.publish(t, "3", map[string]string{fsSet: setNoName, fsFlag: flagFile(2)})
	require.NoError(t, chain.pass(t))

	status = chain.cons.Status()
	assert.Equal(t, second, status.Generation)
	assert.Empty(t, status.Invalid)
}
