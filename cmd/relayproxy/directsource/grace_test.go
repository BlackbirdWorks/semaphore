package directsource_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
)

// A flag set file that is renamed, or deleted and put back, keeps its name and API keys for the grace period: its own
// new place gets them back only for the same file, no other file takes them meanwhile, and after the period the
// file at the new place can.
func TestSource_Get_ClaimGraceRenameAndPutBack(t *testing.T) {
	t.Parallel()

	const (
		grace = 10 * time.Minute
		prod  = setsPrefix + "prod.yaml"
		newer = setsPrefix + "renamed.yaml"
		other = setsPrefix + "other.yaml"
		// a file that takes the key but not the name, and one that takes the name but not the key
		keyOnly  = "name: thief\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
		nameOnly = "name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/b.yaml}\n"
	)

	tests := []struct {
		move       func(store *memStore)
		name       string
		wantReason string
		after      time.Duration
		wantServed int
		// putBack puts the deleted file back where it was, after the time has passed
		putBack bool
	}{
		{
			name:       "renamed, inside the period",
			move:       func(s *memStore) { s.remove(prod); s.put(newer, setProd) },
			after:      grace / 2,
			wantReason: "held for src/flagsets/prod.yaml until",
		},
		{
			name: "renamed, after the period",
			move: func(s *memStore) { s.remove(prod); s.put(newer, setProd) }, after: grace + time.Second,
			wantServed: 1,
		},
		{
			name:       "deleted and put back, inside the period",
			move:       func(s *memStore) { s.remove(prod) },
			after:      grace / 2,
			wantServed: 1,
			putBack:    true,
		},
		{
			name:       "another file takes the key, inside the period",
			move:       func(s *memStore) { s.remove(prod); s.put(other, keyOnly) },
			after:      grace / 2,
			wantReason: "held for src/flagsets/prod.yaml until",
		},
		{
			name:       "another file takes the name, inside the period",
			move:       func(s *memStore) { s.remove(prod); s.put(other, nameOnly) },
			after:      grace / 2,
			wantReason: "held for src/flagsets/prod.yaml until",
		},
		{
			name: "another file takes the key, after the period",
			move: func(s *memStore) { s.remove(prod); s.put(other, keyOnly) }, after: grace + time.Second,
			wantServed: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newFakeClock()
			store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), prod: setProd})
			src := newSourceWith(t, map[string]*memStore{connSrc: store}, func(cfg *directsource.Config) {
				cfg.ClaimGrace, cfg.Now = grace, clk.Now
			}, sourceSpec())

			_, err := round(src, "")
			require.NoError(t, err)

			tt.move(store)

			_, err = round(src, "")
			require.NoError(t, err)

			clk.Advance(tt.after)

			if tt.putBack {
				store.put(prod, setProd)
			}

			_, err = round(src, "")
			require.NoError(t, err)

			status := src.Status()
			assert.Equal(t, tt.wantServed, status.FlagSets)

			switch tt.wantReason {
			case "":
				assert.Empty(t, status.Invalid)
			default:
				require.NotEmpty(t, status.Invalid)
				assert.Contains(t, status.Invalid[0].Reason, tt.wantReason)
				assert.NotContains(t, status.Invalid[0].Reason, "real-key")
			}
		})
	}
}

// The first round after a restart decides the claims as a start without a cache does: what the cache held of the
// flag sets (their last good content) does not decide who owns a name or a key.
func TestSource_Get_SeedDoesNotRestoreOwnership(t *testing.T) {
	t.Parallel()

	prod := setsPrefix + "prod.yaml"
	evil := setsPrefix + "a-evil.yaml"
	evilSet := "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"

	files := map[string]string{fileA: flagFile(1), fileB: flagFile(2), prod: setProd}
	store := newMemStore(files)
	first := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

	held, err := round(first, "")
	require.NoError(t, err)

	restored := restoredOf(t, first, store, held)

	// while the relay was down, the owner of prod went away and another file claimed its name and key
	store.remove(prod)
	store.put(evil, evilSet)

	type decision struct {
		served  int
		invalid int
		file    string
	}

	decide := func(src *directsource.Source) decision {
		_, roundErr := round(src, "")
		require.NoError(t, roundErr)

		status := src.Status()
		out := decision{served: status.FlagSets, invalid: len(status.Invalid)}

		if len(status.Invalid) > 0 {
			out.file = status.Invalid[0].File
		}

		return out
	}

	// the grace period is on: a name that is held for its file would keep the new file out
	build := func() *directsource.Source {
		return newSourceWith(t, map[string]*memStore{connSrc: store}, func(cfg *directsource.Config) {
			cfg.ClaimGrace, cfg.Now = 10*time.Minute, newFakeClock().Now
		}, sourceSpec())
	}

	withCache := build()
	withCache.Seed(restored)

	without := build()

	assert.Equal(t, decide(without), decide(withCache))
	assert.Equal(t, 1, withCache.Status().FlagSets, "the file that holds the name now serves it")
}
