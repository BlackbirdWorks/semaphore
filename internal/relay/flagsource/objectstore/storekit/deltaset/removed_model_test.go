package deltaset_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

const (
	flapSeeds = 20_000
	flapOps   = 60
)

// flapVersion is the version of the one key in the truth; absent is a deleted key.
type flapVersion struct {
	updated, rev int64
	live         bool
}

func (v flapVersion) newerThan(o flapVersion) bool {
	return v.updated > o.updated || v.updated == o.updated && v.rev > o.rev
}

// flapRemoval is the version the relay held when it removed the key, and when.
type flapRemoval struct {
	at  time.Duration
	ver flapVersion
}

// TestSet_RemovedMemoryModel drives one key through delete and re-create cycles with versions that are close together
// (the same update time with a higher revision too), full and delta reads from the current store or a lagging
// replica, primary reads and the grace passing in between. A key the relay removed is not served again at the version
// it held or a lower one until a primary read or the grace; a key re-created at a newer version is served by the
// first read of the current store (no entry blocks a newer version).
func TestSet_RemovedMemoryModel(t *testing.T) {
	t.Parallel()

	for seed := range flapSeeds {
		runFlapSeed(t, seed)
	}
}

type flapModel struct {
	removed *flapRemoval
	set     *deltaset.Set
	clk     *elapsed
	rng     *rand.Rand
	t       *testing.T
	history []flapVersion
	trace   []string
	last    flapVersion
	now     int64
	seed    int
}

func (m *flapModel) failf(format string, args ...any) {
	m.t.Helper()

	tail := m.trace[max(len(m.trace)-14, 0):]
	require.FailNowf(m.t, "model violation", "seed %d: %s\ntrace:\n%s", m.seed, fmt.Sprintf(format, args...),
		strings.Join(tail, "\n"))
}

func runFlapSeed(t *testing.T, seed int) {
	t.Helper()

	set, clk := newSet(t, deltaset.CountMode)
	model := &flapModel{
		t: t, rng: rand.New(rand.NewPCG(uint64(seed), 11)), set: set, clk: clk, seed: seed,
		history: []flapVersion{{}}, now: 1_000_000,
	}
	model.last = flapVersion{updated: model.now}

	for range flapOps {
		clk.advance(time.Duration(model.rng.IntN(20)) * time.Second)

		if model.rng.IntN(3) == 0 {
			model.write()

			continue
		}

		model.read()
	}
}

// write flips the key in the truth: a delete, or a re-create at a higher version (a higher revision of the same
// update time, or a later update time).
func (m *flapModel) write() {
	next := flapVersion{}

	if !m.history[len(m.history)-1].live {
		next = flapVersion{updated: m.last.updated, rev: m.last.rev + 1, live: true}

		if m.rng.IntN(2) == 0 {
			m.now += 1 + int64(m.rng.IntN(2))
			next = flapVersion{updated: max(m.now, m.last.updated+1), live: true}
		}

		m.last = next
	}

	m.history = append(m.history, next)
	m.trace = append(m.trace, fmt.Sprintf("truth %+v", next))
}

func (m *flapModel) read() {
	authority := deltaset.MayLag
	if m.rng.IntN(4) == 0 {
		authority = deltaset.Primary
	}

	snap := m.history[len(m.history)-1]
	current := true

	if authority == deltaset.MayLag && m.rng.IntN(2) == 0 {
		snap = m.history[max(len(m.history)-1-m.rng.IntN(4), 0)]
		current = snap == m.history[len(m.history)-1]
	}

	held := servedVersion(m.set)
	items, count := []deltaset.Item{}, 0

	if snap.live {
		items = append(items, deltaset.Item{
			Key: "k", Updated: snap.updated, Rev: snap.rev, Definition: []byte(`{"v":1}`),
		})
		count = 1
	}

	full := m.apply(snap, items, count, authority)
	after := servedVersion(m.set)

	m.check(held, after, snap, current, authority == deltaset.Primary && full)
}

func (m *flapModel) apply(snap flapVersion, items []deltaset.Item, count int, authority deltaset.Authority) bool {
	plan := m.set.Plan()
	if !plan.Full {
		res := m.set.Delta(deltaset.Read{Items: items, Count: count, HasCount: true})
		m.trace = append(m.trace, fmt.Sprintf("delta %+v -> %v", snap, res.Outcome))
		plan.Full = res.Outcome == deltaset.NeedFull
	}

	if plan.Full {
		m.set.Full(deltaset.Read{Items: items, Count: count, HasCount: true, Authority: authority})
		m.trace = append(m.trace, fmt.Sprintf("full %v %+v", authority, snap))
	}

	return plan.Full
}

func (m *flapModel) check(held, after, snap flapVersion, current, primary bool) {
	m.t.Helper()

	if primary || m.clk.read()-m.removedAt() >= deltaset.DefaultStaleGrace {
		m.removed = nil
	}

	if m.removed != nil && after.live && !after.newerThan(m.removed.ver) {
		m.failf("key served at %+v after the relay removed it at %+v", after, m.removed.ver)
	}

	// a copy at the removed version is the copy a lagging node holds: it waits for the grace, a newer one does not
	if m.liveness(current, snap) && after != snap {
		m.failf("read of the current store holding %+v left %+v", snap, after)
	}

	if m.removed != nil && after.newerThan(m.removed.ver) {
		m.removed = nil
	}

	if held.live && !after.live && m.removed == nil {
		m.removed = &flapRemoval{at: m.clk.read(), ver: held}
	}
}

// liveness tells whether a read of the snapshot must be served at once: the current store holds a version that no
// remembered removal covers.
func (m *flapModel) liveness(current bool, snap flapVersion) bool {
	return current && snap.live && (m.removed == nil || snap.newerThan(m.removed.ver))
}

func (m *flapModel) removedAt() time.Duration {
	if m.removed == nil {
		return m.clk.read()
	}

	return m.removed.at
}

func servedVersion(set *deltaset.Set) flapVersion {
	for _, one := range set.Live() {
		return flapVersion{updated: one.Updated, rev: one.Rev, live: true}
	}

	return flapVersion{}
}
