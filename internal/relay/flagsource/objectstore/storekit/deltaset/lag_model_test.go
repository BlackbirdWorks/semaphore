package deltaset_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

const (
	lagSeeds = 50_000
	lagOps   = 40
	lagKeys  = 4
)

// lagRow is one row of the truth: a live item, or (in tombstone mode) a tombstone.
type lagRow struct {
	def     string
	updated int64
	deleted bool
}

// lagRemoval is a removed key: the version it held and the elapsed time of the removal.
type lagRemoval struct {
	at      time.Duration
	version int64
}

type lagSnap map[string]lagRow

// lagModel drives one set against a history of the truth: reads come from the current truth (a primary, or a caught-up
// replica) or from an earlier point of it (a replica that lags).
type lagModel struct {
	t   *testing.T
	rng *rand.Rand
	set *deltaset.Set
	clk *elapsed
	// served is the highest version served for each key since the last read that may take state back.
	served map[string]int64
	// removed is the version each key held when the relay removed it, and when.
	removed map[string]lagRemoval
	history []lagSnap
	trace   []string
	mode    deltaset.Mode
	now     int64
	seed    int
	// resetPending is true from an operator reset until a primary read or the grace took the older state.
	resetPending bool
}

func (s lagSnap) liveDefs() map[string]string {
	out := map[string]string{}

	for key, r := range s {
		if !r.deleted {
			out[key] = r.def
		}
	}

	return out
}

func (s lagSnap) liveCount() int { return len(s.liveDefs()) }

func (m *lagModel) truth() lagSnap { return m.history[len(m.history)-1] }

func (m *lagModel) logf(format string, args ...any) {
	m.trace = append(m.trace, fmt.Sprintf(format, args...))
}

func (m *lagModel) failf(format string, args ...any) {
	m.t.Helper()
	require.FailNowf(m.t, "model violation", "seed %d: %s\ntrace:\n%s", m.seed, fmt.Sprintf(format, args...),
		joinLines(m.trace))
}

func joinLines(lines []string) string { return strings.Join(lines, "\n") }

func (m *lagModel) write() {
	next := maps.Clone(m.truth())
	key := fmt.Sprintf("k%d", m.rng.IntN(lagKeys))
	m.now += int64(1+m.rng.IntN(20)) * 1000

	cur, has := next[key]

	switch {
	case m.rng.IntN(2) == 0 || !has || cur.deleted:
		next[key] = lagRow{def: fmt.Sprintf("v%d", m.now), updated: m.now}
		m.logf("write %s=v%d@%d", key, m.now, m.now)
	case m.mode == deltaset.TombstoneMode:
		next[key] = lagRow{updated: m.now, deleted: true}
		m.logf("tombstone %s@%d", key, m.now)
	default:
		delete(next, key)
		m.logf("delete %s", key)
	}

	m.history = append(m.history, next)
}

// reset restores an older state of the store (an operator restore): the old rows with their old update times.
func (m *lagModel) reset() {
	old := m.history[m.rng.IntN(len(m.history))]
	m.history = append(m.history, maps.Clone(old))
	m.resetPending = true
	m.logf("reset to an older state")
}

func (m *lagModel) snapshot(authority deltaset.Authority) (lagSnap, string) {
	if authority == deltaset.Primary || m.rng.IntN(3) == 0 {
		return m.truth(), "current"
	}

	back := 1 + m.rng.IntN(min(4, len(m.history)))
	idx := max(len(m.history)-1-back, 0)

	return m.history[idx], fmt.Sprintf("back%d", back)
}

func lagItems(snap lagSnap, since int64, full bool) []deltaset.Item {
	var out []deltaset.Item

	for _, key := range slices.Sorted(maps.Keys(snap)) {
		r := snap[key]
		if !full && r.updated < since {
			continue
		}

		out = append(out, deltaset.Item{Key: key, Definition: []byte(r.def), Updated: r.updated, Deleted: r.deleted})
	}

	return out
}

// pass is one pass of the adapter: plan, read, apply (a delta that answers NeedFull is followed by the full read).
func (m *lagModel) pass() {
	authority := deltaset.MayLag
	if m.rng.IntN(3) == 0 {
		authority = deltaset.Primary
	}

	plan := m.set.Plan()
	snap, from := m.snapshot(authority)
	before := m.set.Stats()

	liveBefore := m.set.Live()

	if !plan.Full {
		res := m.set.Delta(deltaset.Read{
			Items: lagItems(snap, plan.Since, false), Count: snap.liveCount(), HasCount: true,
		})
		m.logf("delta from %s -> %v", from, res.Outcome)

		if res.Outcome != deltaset.NeedFull {
			m.check(&before, liveBefore, false, deltaset.MayLag, snap)

			return
		}

		plan.Full = true
	}

	m.set.Full(deltaset.Read{Items: lagItems(snap, 0, true), Count: snap.liveCount(), HasCount: true,
		Authority: authority})
	m.logf("full %v from %s (%v)", authority, from, plan.Reason)
	m.check(&before, liveBefore, true, authority, snap)
}

func (m *lagModel) check(before *deltaset.Stats, liveBefore []deltaset.Item, full bool, authority deltaset.Authority,
	snap lagSnap) {
	m.t.Helper()

	stats := m.set.Stats()
	live := m.set.Live()
	got := map[string]string{}
	versions := map[string]int64{}

	for _, one := range live {
		got[one.Key] = string(one.Definition)
		versions[one.Key] = one.Updated
	}

	accepted := stats.StaleAccepted > before.StaleAccepted
	primary := full && authority == deltaset.Primary
	free := primary || accepted

	// (i) a primary full read of the truth leaves exactly the truth (a primary reads the current truth)
	if primary {
		want := m.truth().liveDefs()
		if !maps.Equal(got, want) {
			m.failf("after a primary full read held %v, truth %v", got, want)
		}
	}

	m.checkMark(before.HighWater, &stats, live, free, full)
	m.checkRemovals(liveBefore, got, snap, free)
	m.checkVersions(versions, free)
	m.checkRemoved(liveBefore, versions, free)

	// (vi) after a read that was older the next plan is a full read
	if stats.Lagging && !m.set.Plan().Full {
		m.failf("lagging but the next plan is a delta")
	}

	if primary || accepted {
		m.resetPending = false
	}
}

// checkMark is invariant (iv). The mark moves back only for a primary read or the grace, or when a read that is not
// older replaced the held items (then the mark is the newest update time of that read: in CountMode exactly the newest
// held item). It is never above the newest update time the store ever held (a delta would skip what it has not seen),
// and a read that is older never moves it back.
func (m *lagModel) checkMark(before int64, stats *deltaset.Stats, live []deltaset.Item, free, full bool) {
	after := stats.HighWater

	if after > m.everNewest() {
		m.failf("mark %d above anything the store ever held", after)
	}

	if after < before && !free && stats.Lagging {
		m.failf("mark went back %d -> %d by a read that is older", before, after)
	}

	if m.mode == deltaset.CountMode && full && !stats.Lagging && after != newest(live) {
		m.failf("mark %d after a read that is not older, newest held item %d", after, newest(live))
	}
}

func (m *lagModel) everNewest() int64 {
	var out int64

	for _, snap := range m.history {
		out = max(out, top(snap))
	}

	return out
}

func runLagSeed(t *testing.T, seed int) {
	t.Helper()

	rng := rand.New(rand.NewPCG(uint64(seed), 7))
	mode := deltaset.CountMode

	if seed%2 == 1 {
		mode = deltaset.TombstoneMode
	}

	clk := &elapsed{}
	set, err := deltaset.New(deltaset.Config{Mode: mode, Elapsed: clk.read})
	require.NoError(t, err)

	model := &lagModel{
		t: t, rng: rng, set: set, clk: clk, mode: mode, seed: seed, now: 1_000_000,
		history: []lagSnap{{}}, served: map[string]int64{}, removed: map[string]lagRemoval{},
	}

	for range lagOps {
		switch n := rng.IntN(10); {
		case n < 4:
			model.write()
		case n == 4 && rng.IntN(6) == 0:
			model.reset()
		default:
			clk.advance(time.Duration(rng.IntN(25)) * time.Second)
			model.pass()
		}
	}

	// liveness: reads of the current truth that may lag but are not older converge within the grace, whatever came
	// before (a reset included)
	for range 3 {
		clk.advance(31 * time.Second)
		model.pass2()
	}

	want := model.truth().liveDefs()
	got := map[string]string{}

	for _, one := range set.Live() {
		got[one.Key] = string(one.Definition)
	}

	if !maps.Equal(got, want) {
		model.failf("no convergence: held %v, truth %v", got, want)
	}
}

// pass2 is a full read of the current truth from a node that may lag.
func (m *lagModel) pass2() {
	snap := m.truth()
	m.set.Plan()
	m.set.Full(deltaset.Read{Items: lagItems(snap, 0, true), Count: snap.liveCount(), HasCount: true})
	m.logf("settle full MayLag current")
}

func TestSet_LagModel(t *testing.T) {
	t.Parallel()

	for seed := range lagSeeds {
		runLagSeed(t, seed)
	}
}

func top(s lagSnap) int64 {
	var out int64

	for _, r := range s {
		out = max(out, r.updated)
	}

	return out
}

// checkRemovals is invariant (iii): a read that may lag removes a held item only when the truth lacks it.
func (m *lagModel) checkRemovals(liveBefore []deltaset.Item, got map[string]string, snap lagSnap, free bool) {
	if free {
		return
	}

	for _, held := range liveBefore {
		if _, ok := got[held.Key]; ok {
			continue
		}

		_, seen := snap[held.Key]
		if r, in := m.truth()[held.Key]; in && !r.deleted && !seen && !m.resetPending && held.Updated > top(snap) {
			m.failf("item %s removed by a read that may lag, truth still has it", held.Key)
		}
	}
}

// checkVersions is invariant (ii): no item is served at a version older than one served before.
func (m *lagModel) checkVersions(versions map[string]int64, free bool) {
	if free {
		m.served = map[string]int64{}
	}

	for key := range m.served {
		if _, ok := versions[key]; !ok {
			delete(m.served, key)
		}
	}

	for key, ver := range versions {
		if ver < m.served[key] && !m.resetPending {
			m.failf("item %s served at version %d after %d", key, ver, m.served[key])
		}

		m.served[key] = max(m.served[key], ver)
	}
}

// checkRemoved is invariant (vii): a key the relay removed is not served again at the version it held or a lower one,
// unless a primary read, the grace or a reset took the older state.
func (m *lagModel) checkRemoved(liveBefore []deltaset.Item, versions map[string]int64, free bool) {
	if free {
		m.removed = map[string]lagRemoval{}
	}

	now := m.clk.read()

	for key, gone := range m.removed {
		ver, back := versions[key]

		switch {
		case !back:
		case ver > gone.version:
			delete(m.removed, key)
		case now-gone.at >= deltaset.DefaultStaleGrace || m.resetPending:
			delete(m.removed, key)
		default:
			m.failf("item %s served at version %d after the relay removed it at %d", key, ver, gone.version)
		}
	}

	for _, held := range liveBefore {
		if _, ok := versions[held.Key]; !ok {
			m.removed[held.Key] = lagRemoval{at: now, version: held.Updated}
		}
	}
}

func newest(items []deltaset.Item) int64 {
	var out int64

	for _, one := range items {
		out = max(out, one.Updated)
	}

	return out
}
