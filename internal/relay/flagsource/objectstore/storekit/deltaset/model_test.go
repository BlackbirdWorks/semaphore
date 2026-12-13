package deltaset_test

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

const (
	modelSeeds = 200
	modelOps   = 200
	modelKeys  = 6
)

type modelRecord struct {
	def     string
	updated int64
	rev     int64
	deleted bool
}

// modelStore is a reference store: a delta query by update time (items without one are in no delta), a live count,
// hard delete and tombstone delete.
type modelStore struct {
	rows map[string]modelRecord
}

func (m *modelStore) read(since int64, fullTombs bool) []deltaset.Item {
	var out []deltaset.Item

	for key, r := range m.rows {
		full := since < 0
		if full && r.deleted && !fullTombs || !full && (r.updated <= 0 || r.updated < since) {
			continue
		}

		out = append(out, deltaset.Item{Key: key, Definition: []byte(r.def), Updated: r.updated, Rev: r.rev,
			Deleted: r.deleted})
	}

	return out
}

func (m *modelStore) live() map[string]string {
	out := map[string]string{}

	for key, r := range m.rows {
		if !r.deleted {
			out[key] = r.def
		}
	}

	return out
}

type model struct {
	t         *testing.T
	rng       *rand.Rand
	store     *modelStore
	set       *deltaset.Set
	clk       *elapsed
	mode      deltaset.Mode
	now       int64
	fullTombs bool
	wild      bool
	// writes since the last pass, to know which disciplined cases the rule may miss
	inserted, hardDeleted bool
	lastModified          int64
}

// write is one writer action.
func (m *model) write() {
	key := fmt.Sprintf("k%d", m.rng.IntN(modelKeys))
	cur, held := m.store.rows[key]
	def := fmt.Sprintf("v%d", m.rng.IntN(1_000_000))

	updated := m.now - m.rng.Int64N(deltaset.DefaultOverlap.Milliseconds()/2)
	if held {
		updated = max(updated, cur.updated+1)
	}

	switch kind := m.rng.IntN(10); {
	case kind < 5:
		if !held || cur.deleted {
			m.inserted = true
		}

		m.store.rows[key] = modelRecord{def: def, updated: updated}
	case kind < 7 && m.mode == deltaset.TombstoneMode:
		m.store.rows[key] = modelRecord{updated: updated, deleted: true}
	case kind < 7 && held && !cur.deleted:
		delete(m.store.rows, key)

		m.hardDeleted = true
	default:
		m.now += m.rng.Int64N(minute)
	}
}

// wildWrite breaks the writer rules: no update time, past, equal and far-future times, hard deletes in both modes.
//
// Root cause of the rare wild-writer runs in which a delta ends without a live key that the store holds, with an
// update time inside the delta window: case 5 writes a tombstone at m.now, which a delta holds; the default case
// (or case 1 or 2) then re-creates the key with a lower update time. The apply rule refuses an older item, so the key
// is missing until the next full read, which is authoritative (checked at the end of run). A real adapter meets the
// same when the re-creating writer's clock is behind the deleter's by less than the overlap; it is the limit named in
// the package doc, not an artefact of this model or of a fake delta query. TestSet_Delta_ApplyRule pins the sequence.
func (m *model) wildWrite() {
	key := fmt.Sprintf("k%d", m.rng.IntN(modelKeys))
	def := fmt.Sprintf("v%d", m.rng.IntN(1000))

	switch m.rng.IntN(9) {
	case 0:
		m.store.rows[key] = modelRecord{def: def}
	case 1:
		m.store.rows[key] = modelRecord{def: def, updated: m.now - 90*minute}
	case 2:
		m.store.rows[key] = modelRecord{def: def, updated: m.store.rows[key].updated}
	case 3:
		m.store.rows[key] = modelRecord{def: def, updated: m.now + 1000*minute}
	case 4:
		delete(m.store.rows, key)
	case 5:
		m.store.rows[key] = modelRecord{updated: m.now, deleted: true}
	case 6:
		m.now += m.rng.Int64N(180 * minute)
	default:
		m.store.rows[key] = modelRecord{def: def, updated: m.now - m.rng.Int64N(5*minute)}
	}
}

// pass is what an adapter does in one pass; it reports whether the pass ended in a full read.
func (m *model) pass() bool {
	plan := m.set.Plan()
	full := plan.Full

	if !full {
		r := deltaset.Read{Items: m.store.read(plan.Since, true), Count: len(m.store.live()), HasCount: true}
		if m.mode == deltaset.TombstoneMode {
			r.HasCount = false
		}

		if m.set.Delta(r).Outcome == deltaset.NeedFull {
			full = true
		}
	}

	if full {
		m.set.Full(deltaset.Read{Items: m.store.read(-1, m.fullTombs), Count: len(m.store.live()),
			HasCount: m.mode == deltaset.CountMode})
	}

	return full
}

func (m *model) run() {
	for range modelOps {
		for range m.rng.IntN(4) {
			if m.wild {
				m.wildWrite()
			} else {
				m.write()
			}
		}

		if m.rng.IntN(20) == 0 {
			m.clk.advance(deltaset.DefaultReconcileEvery)
		}

		full := m.pass()
		got, want := defs(m.set), m.store.live()

		switch {
		case full && m.set.Stats().Lagging:
			// a full read that lacks a held item newer than everything it holds may come from a store that is
			// behind: it is the store once the grace has passed
			m.clk.advance(deltaset.DefaultStaleGrace)
			require.True(m.t, m.pass())
			require.Equal(m.t, want, defs(m.set), "a full read is the store after the grace")
		case full:
			require.Equal(m.t, want, got, "a full read is the store")
		case !m.wild && m.mode == deltaset.TombstoneMode:
			require.Equal(m.t, want, got, "disciplined tombstone writers: every committed pass is the store")
		case !m.wild && (!m.inserted || !m.hardDeleted):
			require.Equal(m.t, want, got, "disciplined count writers: the count sees a delete")
		}

		m.inserted, m.hardDeleted = false, false

		if mod := m.set.Modified(); !mod.IsZero() {
			require.GreaterOrEqual(m.t, mod.UnixMilli(), m.lastModified, "Modified never goes back")
			m.lastModified = mod.UnixMilli()
		}

		m.now += minute
	}

	// the backstop heals everything
	m.clk.advance(deltaset.DefaultBackstopEvery)
	require.True(m.t, m.pass())

	if m.set.Stats().Lagging {
		m.clk.advance(deltaset.DefaultStaleGrace)
		require.True(m.t, m.pass())
	}

	assert.Equal(m.t, m.store.live(), defs(m.set))
}

func TestSet_Model(t *testing.T) {
	t.Parallel()

	for _, mode := range []deltaset.Mode{deltaset.CountMode, deltaset.TombstoneMode} {
		for _, wild := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/wild=%t", mode, wild), func(t *testing.T) {
				t.Parallel()

				for seed := range uint64(modelSeeds) {
					set, clk := newSet(t, mode)
					sim := &model{
						t: t, rng: rand.New(rand.NewPCG(seed, 7)), store: &modelStore{rows: map[string]modelRecord{}},
						set: set, clk: clk, mode: mode, now: 1_000_000 * minute, wild: wild,
						fullTombs: seed%2 == 0,
					}

					sim.run()
					require.False(t, t.Failed(), "seed %d", seed)
				}
			})
		}
	}
}
