package flagdata_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/filestore"
)

const (
	flagsDir = "flags"
	fsSet    = "flagsets/one.yaml"
	fsFlag   = "flags/a.yaml"
)

// fileChain is a change source and a consumer on a directory, as the `file` connection reads it.
func fileChain(t *testing.T, root string, store objectstore.ObjectStore) *chain {
	t.Helper()

	files, err := filestore.New(root)
	require.NoError(t, err)

	t.Cleanup(func() { _ = files.Close() })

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

// tearingStore changes the file between the two reads of a pass, as a writer that is still writing does.
type tearingStore struct {
	objectstore.ObjectStore

	root string
	arm  atomic.Bool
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

	return obj, err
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

	t.Cleanup(func() { _ = files.Close() })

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

// configMapMount lays a directory out as kubelet lays out a ConfigMap volume: the files live in a versioned directory,
// ..data is a link to it, and each top-level name is a link through ..data. A new version is a new directory, a new
// link renamed over ..data, and the old directory removed.
type configMapMount struct {
	root    string
	current string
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
