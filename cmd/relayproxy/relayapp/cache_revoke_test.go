package relayapp_test

import (
	"encoding/json/v2"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	cacheConnTwo = "second"
	cacheKeyOne  = "cache-k1"
	cacheKeyTwo  = "cache-k2"
	cacheKeyB    = "cache-kb"
	cacheSetA    = "flagsets/a.yaml"
	cacheSetB    = "flagsets/b.yaml"
	cacheFlagA   = "flags/a.yaml"
	cacheFlagB   = "flags/b.yaml"
)

type cacheRevokeCase struct {
	name        string
	mutate      func(t *testing.T, dir string)
	wantRefused []string
	wantAllowed []string
}

func putStoreFile(t *testing.T, dir, rel, body string) {
	t.Helper()

	full := filepath.Join(dir, filepath.FromSlash(rel))
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o750))
	require.NoError(t, os.WriteFile(full, []byte(body), 0o600))
}

func writeInitialRevokeStore(t *testing.T, dir string) {
	t.Helper()

	putStoreFile(t, dir, cacheFlagA, flagYAML(1))
	putStoreFile(t, dir, cacheFlagB, flagYAML(2))
	putStoreFile(t, dir, cacheSetA, "name: a\napiKeys: ["+cacheKeyOne+"]\nflags:\n  - {key: "+cacheFlagA+"}\n")
	putStoreFile(t, dir, cacheSetB, "name: b\napiKeys: ["+cacheKeyB+"]\nflags:\n  - {key: "+cacheFlagB+"}\n")
}

func twoConnExtra(dirOne, dirTwo, cacheDir string) string {
	return "version: 2\n" +
		"cacheDir: " + cacheDir + "\n" +
		"connections:\n" +
		"  " + connName + ": {type: file, path: " + dirOne + "}\n" +
		"  " + cacheConnTwo + ": {type: file, path: " + dirTwo + "}\n" +
		"flagSets:\n" +
		"  jitter: 0\n" +
		"  sources:\n" +
		"    - {connection: " + connName + ", prefix: flagsets/}\n" +
		"    - {connection: " + cacheConnTwo + ", prefix: flagsets/}\n"
}

func startTwoConnRelay(
	t *testing.T,
	dirOne, dirTwo, cacheDir string,
) *relayRig {
	t.Helper()

	raw := twoConnExtra(dirOne, dirTwo, cacheDir)

	return startRelay(t, &rigOptions{
		shareStore: &store{t: t, dir: dirOne, gen: 1},
		remote:     &remoteStore{lanes: 2},
		readFile: func(string) ([]byte, error) {
			return []byte(raw), nil
		},
	})
}

func stateInfoOf(t *testing.T, rig *relayRig) model.StateInfo {
	t.Helper()

	status, body := get(t, rig.opsURL+infoPath, http.Header{headerAccept: {mimeJSON}})
	require.Equal(t, http.StatusOK, status, body)

	var info struct {
		Config struct {
			State model.StateInfo `json:"state"`
		} `json:"config"`
	}

	require.NoError(t, json.Unmarshal([]byte(body), &info, jsonkit.Lenient()))

	return info.Config.State
}

func awaitSaved(t *testing.T, rig *relayRig, minSaves uint64) {
	t.Helper()

	require.Eventually(t, func() bool {
		st := stateInfoOf(t, rig)

		return st.Saves >= minSaves && st.LastSaveError == ""
	}, waitBound, 5*time.Millisecond, rig.stderr.String())
}

func TestRunCacheDirRevokedKeysNeverRestoredWithUnreadConnection(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("an unreadable store directory needs a non-root user")
	}

	tests := []cacheRevokeCase{
		{
			name: "key K1 changed to K2",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetA,
					"name: a\napiKeys: ["+cacheKeyTwo+"]\nflags:\n  - {key: "+cacheFlagA+"}\n",
				)
			},
			wantRefused: []string{cacheKeyOne},
			wantAllowed: []string{cacheKeyTwo, cacheKeyB},
		},
		{
			name: "key K1 changed to K2 with held flag file",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetA,
					"name: a\napiKeys: ["+cacheKeyTwo+"]\nflags:\n  - {key: "+cacheFlagA+"}\n",
				)
				putStoreFile(t, dir, cacheFlagA, "f: [broken")
			},
			wantRefused: []string{cacheKeyOne},
			wantAllowed: []string{cacheKeyTwo, cacheKeyB},
		},
		{
			name: "set becomes public",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetA,
					"name: a\npublic: true\nflags:\n  - {key: "+cacheFlagA+"}\n",
				)
			},
			wantRefused: []string{cacheKeyOne},
			wantAllowed: []string{cacheKeyB},
		},
		{
			name: "new key list also takes the key of set b",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetB,
					"name: b\napiKeys: ["+cacheKeyB+", "+cacheKeyOne+"]\nflags:\n  - {key: "+cacheFlagB+"}\n",
				)
			},
			wantRefused: []string{cacheKeyB},
			wantAllowed: []string{cacheKeyOne},
		},
		{
			name: "set file removed",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.Remove(filepath.Join(dir, filepath.FromSlash(cacheSetA))))
			},
			wantRefused: []string{cacheKeyOne},
			wantAllowed: []string{cacheKeyB},
		},
		{
			name: "set renamed and K1 changed to K2",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetA,
					"name: a-renamed\napiKeys: ["+cacheKeyTwo+"]\nflags:\n  - {key: "+cacheFlagA+"}\n",
				)
			},
			wantRefused: []string{cacheKeyOne},
			wantAllowed: []string{cacheKeyTwo, cacheKeyB},
		},
		{
			name: "new key list is not valid (empty key)",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetA,
					"name: a\napiKeys: [\"\"]\nflags:\n  - {key: "+cacheFlagA+"}\n",
				)
			},
			wantRefused: []string{cacheKeyOne},
			wantAllowed: []string{cacheKeyB},
		},
		{
			name: "set b takes the key of a and is refused",
			mutate: func(t *testing.T, dir string) {
				t.Helper()
				putStoreFile(
					t,
					dir,
					cacheSetB,
					"name: b\napiKeys: ["+cacheKeyOne+"]\nflags:\n  - {key: "+cacheFlagB+"}\n",
				)
			},
			wantRefused: []string{cacheKeyB},
			wantAllowed: []string{cacheKeyOne},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runCacheRevokeCase(t, tt)
		})
	}
}

func runCacheRevokeCase(t *testing.T, tt cacheRevokeCase) {
	t.Helper()

	dirOne := t.TempDir()
	dirTwo := t.TempDir()
	cacheDir := filepath.Join(t.TempDir(), "state")

	writeInitialRevokeStore(t, dirOne)

	// Step 1: start with conn1 only so cacheDir holds K1 and Kb.
	first := startRelay(t, &rigOptions{
		shareStore: &store{t: t, dir: dirOne, gen: 1},
		flags:      []string{"--cache-dir=" + cacheDir},
	})
	first.awaitGeneration(1)
	awaitSaved(t, first, 1)
	first.cancel()
	assert.Equal(t, 0, first.awaitCode())

	// Step 2: make conn2 unreadable and start with both connections.
	takeDown(t, &store{t: t, dir: dirTwo})

	second := startTwoConnRelay(t, dirOne, dirTwo, cacheDir)
	second.awaitRound(func(flagruntime.RoundResult) bool { return true })
	second.tickRound()

	status, _ := get(t, second.opsURL+readyPath, nil)
	assert.Equal(t, http.StatusServiceUnavailable, status, "conn2 has never been read")

	// Step 3: mutate conn1 and wait for the running relay to reflect and persist the change.
	savesBefore := stateInfoOf(t, second).Saves
	tt.mutate(t, dirOne)
	second.tickRound()

	require.Eventually(t, func() bool {
		for _, key := range tt.wantRefused {
			code, _ := second.evaluate(key)
			if code != http.StatusUnauthorized {
				return false
			}
		}

		for _, key := range tt.wantAllowed {
			code, _ := second.evaluate(key)
			if code != http.StatusOK {
				return false
			}
		}

		return true
	}, waitBound, 5*time.Millisecond, second.stderr.String())

	awaitSaved(t, second, savesBefore+1)
	second.cancel()
	assert.Equal(t, 0, second.awaitCode())

	// Step 4: make conn1 unreadable too and restart from cacheDir.
	takeDown(t, &store{t: t, dir: dirOne})

	third := startTwoConnRelay(t, dirOne, dirTwo, cacheDir)
	third.awaitRound(func(flagruntime.RoundResult) bool { return true })

	for _, key := range tt.wantRefused {
		code, _ := third.evaluate(key)
		assert.Equal(t, http.StatusUnauthorized, code, "refused key %s must not be restored", key)
	}

	for _, key := range tt.wantAllowed {
		code, _ := third.evaluate(key)
		assert.Equal(t, http.StatusOK, code, "allowed key %s must be restored", key)
	}
}

func TestRunRetriesFailedCacheSaveOnQuietPass(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("a read-only cache directory needs a non-root user")
	}

	dirOne := t.TempDir()
	cacheDir := filepath.Join(t.TempDir(), "state")

	writeInitialRevokeStore(t, dirOne)

	first := startRelay(t, &rigOptions{
		shareStore: &store{t: t, dir: dirOne, gen: 1},
		flags:      []string{"--cache-dir=" + cacheDir},
	})
	first.awaitGeneration(1)
	awaitSaved(t, first, 1)

	// Make cacheDir read-only so saving the key rotation fails.
	require.NoError(t, os.Chmod(cacheDir, 0o500))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = os.Chmod(cacheDir, 0o700) })

	putStoreFile(t, dirOne, cacheSetA, "name: a\napiKeys: ["+cacheKeyTwo+"]\nflags:\n  - {key: "+cacheFlagA+"}\n")
	first.tickRound()

	var savesBefore uint64

	require.Eventually(t, func() bool {
		st := stateInfoOf(t, first)
		savesBefore = st.Saves

		return st.SaveErrors >= 1 && st.LastSaveError == statedir.ReasonDenied
	}, waitBound, 5*time.Millisecond, first.stderr.String())

	// Restore write permission and run one quiet poll pass with no flag changes.
	require.NoError(t, os.Chmod(cacheDir, 0o700))
	first.tickRound()

	require.Eventually(t, func() bool {
		st := stateInfoOf(t, first)

		return st.Saves > savesBefore && st.LastSaveError == "" && st.SaveErrors >= 1
	}, waitBound, 5*time.Millisecond, first.stderr.String())

	first.cancel()
	assert.Equal(t, 0, first.awaitCode())

	takeDown(t, &store{t: t, dir: dirOne})

	second := startRelay(t, &rigOptions{
		shareStore: &store{t: t, dir: dirOne, gen: 1},
		flags:      []string{"--cache-dir=" + cacheDir},
	})
	second.awaitRound(func(flagruntime.RoundResult) bool { return true })

	code, _ := second.evaluate(cacheKeyOne)
	assert.Equal(t, http.StatusUnauthorized, code, "old key K1 must stay refused after retry and restart")

	code, _ = second.evaluate(cacheKeyTwo)
	assert.Equal(t, http.StatusOK, code, "new key K2 must be served after retry and restart")
}
