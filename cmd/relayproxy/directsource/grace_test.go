package directsource_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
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

	tests := []struct {
		change func(store *memStore)
		name   string
	}{
		{
			name: "the owner went away and another file claimed its name and key",
			change: func(store *memStore) {
				store.remove(prod)
				store.put(evil, evilSet)
			},
		},
		{
			name:   "the owner stays and another file claims its name and key",
			change: func(store *memStore) { store.put(evil, evilSet) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), prod: setProd})
			first := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

			held, err := round(first, "")
			require.NoError(t, err)

			restored := restoredOf(t, first, store, held)

			// while the relay was down
			tt.change(store)

			type decision struct {
				files   []string
				served  int
				invalid int
			}

			decide := func(src *directsource.Source) decision {
				_, roundErr := round(src, "")
				if roundErr != nil {
					require.ErrorIs(t, roundErr, manifestreader.ErrNotModified)
				}

				status := src.Status()
				out := decision{served: status.FlagSets, invalid: len(status.Invalid)}

				for _, problem := range status.Invalid {
					out.files = append(out.files, problem.File+": "+problem.Reason)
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

			assert.Equal(t, decide(build()), decide(withCache))
		})
	}
}

// A file that loses two claims in one pass (its name and an API key) moves to its last good version once, and keeps
// serving it: the last good version is not skipped.
func TestSource_Get_TwoLostClaimsKeepLastGood(t *testing.T) {
	t.Parallel()

	prod := setsPrefix + "prod.yaml"
	team := setsPrefix + "team.yaml"
	teamOld := "name: team\napiKeys: [team-key]\nflags:\n  - {key: flags/b.yaml}\n"
	// the new version takes the name and the API key of prod
	teamNew := "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"

	store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), prod: setProd, team: teamOld})
	src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

	first, err := round(src, "")
	require.NoError(t, err)
	assert.Equal(t, 2, src.Status().FlagSets)

	store.put(team, teamNew)

	_, err = round(src, first.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)

	status := src.Status()
	assert.Equal(t, 2, status.FlagSets, "both flag sets are still served")
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "team.yaml")
	assert.True(t, status.Invalid[0].KeptPrevious)
}

// A reservation that is over holds nothing, in the round that follows its end as in any later one: a file that comes
// back after the period has no precedence over another that claims the same name.
func TestSource_Get_ExpiredReservationHoldsNothing(t *testing.T) {
	t.Parallel()

	const grace = 10 * time.Minute

	prod := setsPrefix + "prod.yaml"
	rival := setsPrefix + "rival.yaml"
	clk := newFakeClock()

	store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), prod: setProd})
	src := newSourceWith(t, map[string]*memStore{connSrc: store}, func(cfg *directsource.Config) {
		cfg.ClaimGrace, cfg.Now = grace, clk.Now
	}, sourceSpec())

	_, err := round(src, "")
	require.NoError(t, err)

	store.remove(prod)

	_, err = round(src, "")
	require.NoError(t, err)

	clk.Advance(grace + time.Second)
	store.put(prod, setProd)
	store.put(rival, "name: prod\napiKeys: [rival-key]\nflags:\n  - {key: flags/b.yaml}\n")

	_, err = round(src, "")
	require.NoError(t, err)

	status := src.Status()
	assert.Zero(t, status.FlagSets)
	require.Len(t, status.Invalid, 2)
	assert.Contains(t, status.Invalid[0].Reason, "none of them held it before")
}

// Two flag set files name one missing flag file: when it exists and one of the files changed, it is read at once, although
// the other file waits for the end of its backoff.
func TestSource_Get_DueReadBeatsDeferredRead(t *testing.T) {
	t.Parallel()

	const (
		flagX = "flags/x.yaml"
		twoOf = "apiKeys: [%s]\nflags:\n  - {key: " + flagX + "}\n"
	)

	store := newMemStore(map[string]string{
		setsPrefix + "one.yaml": fmt.Sprintf(twoOf, "k"), setsPrefix + "two.yaml": fmt.Sprintf(twoOf, "k"),
	})
	src := newSource(t, map[string]*memStore{connSrc: store}, sourceSpec())

	// rounds 1 to 3 ask in 1 and 3; the wait after 3 lasts until round 7
	for range 4 {
		_, err := round(src, "")
		require.NoError(t, err)
	}

	store.put(flagX, flagFile(1))
	store.put(setsPrefix+"two.yaml", fmt.Sprintf(twoOf, "k2"))

	_, err := round(src, "")
	require.NoError(t, err)

	status := src.Status()
	assert.Equal(t, 2, status.FlagSets, "the flag file is read at once, for the file that changed and the other")
}
