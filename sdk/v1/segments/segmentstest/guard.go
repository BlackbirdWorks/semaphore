package segmentstest

import (
	"context"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The guard table. The lock rule is a property of the port: every method of [store.Store] that changes anything that
// belongs to a segment takes the token of the lock of the call (a lease, or the token of its change) and the store
// refuses a token that does not hold a live lock. This table runs every such method through four situations and
// compares a full dump of the segment (members, record, pending mark, version key, lock) before and after. A method
// that is added to the port must be added to one of the two lists below, or [guardedMethods] fails the suite.

// mutatingMethods are the methods of the port that change a segment: each one has a row of the guard table.
func mutatingMethods() []string {
	return []string{"Announce", "Apply", "ClearPending", "Replace", "SetPending", "WriteMeta"}
}

// lockFreeMethods are the methods of the port that take no lease, by design: they read, or they are the lock itself
// (Lock takes it, Renew pushes it for the token that holds it, Unlock compares the token), or they only judge a plan.
func lockFreeMethods() []string {
	return []string{"Check", "Contains", "Count", "Lock", "Meta", "Renew", "Scan", "Unlock", "Value"}
}

// stagingMethods are the methods of the staging set of a streamed write. A staging set is not part of the segment (the
// dump above cannot see it), and a store may have none ([store.ErrNoStaging]), so the guard table cannot hold a row of
// them: the contract suite has a case of its own for the lock check of Stage.
func stagingMethods() []string { return []string{"Stage", "Staging", "Unstage"} }

// guardedMethods fails when the port has a method that is on neither list.
func guardedMethods(t *testing.T) {
	t.Helper()

	var have []string

	for method := range reflect.TypeFor[store.Store]().Methods() {
		have = append(have, method.Name)
	}

	want := slices.Concat(mutatingMethods(), lockFreeMethods(), stagingMethods())

	slices.Sort(have)
	slices.Sort(want)

	assert.Equal(t, want, have,
		"a method of the port is on neither list: a method that changes a segment needs a row of the guard table "+
			"and a token; one that does not is named in lockFreeMethods")
}

// seeded is the number of members that the guard table seeds a segment with.
const seeded = 2

// guardRow is one mutating method: call sends it with a token and says what the store answered, as an error that wraps
// [store.ErrLockNotHeld] for a refusal.
type guardRow struct {
	call    func(ctx context.Context, backend store.Store, ref *store.Ref, token string) error
	name    string
	skipFor store.Layout
}

// guardVersionKey is the version key of a segment under test.
func guardVersionKey(ref *store.Ref) string { return "contract:" + ref.Name + ":version" }

func guardRows() []guardRow {
	write := func(token string) *store.MetaWrite {
		return &store.MetaWrite{
			UpdatedAt: time.Date(2026, time.December, 10, 10, 0, 0, 0, time.UTC), Layout: store.LayoutSet,
			Mode: modeSnapshot, Members: counted, HasMembers: true, ClearPending: token,
		}
	}

	return []guardRow{
		{name: "Apply", call: func(ctx context.Context, backend store.Store, ref *store.Ref, token string) error {
			_, held, err := backend.Apply(ctx, ref, &store.Change{
				Token: token, Batches: [][]string{{"new-member"}}, TTL: lockTTL,
			})
			if err == nil && !held {
				return fmt.Errorf("apply: %w", store.ErrLockNotHeld)
			}

			return wrapStep("apply", err)
		}},
		{name: "Replace", skipFor: store.LayoutKeys, call: func(
			ctx context.Context, backend store.Store, ref *store.Ref, token string,
		) error {
			_, err := backend.Replace(ctx, ref, replacement(token, false, "replaced"))

			return wrapStep("replace", err)
		}},
		{name: "Announce", call: func(ctx context.Context, backend store.Store, ref *store.Ref, token string) error {
			return wrapStep("announce", backend.Announce(ctx, leaseOf(ref, token), guardVersionKey(ref), "v-new"))
		}},
		{name: "WriteMeta", call: func(ctx context.Context, backend store.Store, ref *store.Ref, token string) error {
			meta := metaKeyOf(ref)
			_, err := backend.WriteMeta(ctx, leaseOf(ref, token), meta, write("seed-mark"))

			return wrapStep("write meta", err)
		}},
		{name: "SetPending", call: func(ctx context.Context, backend store.Store, ref *store.Ref, token string) error {
			meta := metaKeyOf(ref)
			_, err := backend.SetPending(ctx, leaseOf(ref, token), meta, "new-mark")

			return wrapStep("set pending", err)
		}},
		{
			name: "ClearPending",
			call: func(ctx context.Context, backend store.Store, ref *store.Ref, token string) error {
				meta := metaKeyOf(ref)

				return wrapStep("clear pending", backend.ClearPending(ctx, leaseOf(ref, token), meta, "seed-mark"))
			},
		},
	}
}

// wrapStep names the step of a row in its error, and keeps nil as nil.
func wrapStep(step string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", step, err)
}

// segmentDump is everything of a segment that a port can read. The staging keys of a swap on Valkey and Redis (the
// temporary and the old set, named by the token of the run) are out of it: the port has no method that lists them, and
// a refused Replace stages nothing before the lock is checked (its first script is the claim). A key that a run left is
// named by its token, so it can never mix with a later run, and it is reclaimed by the next import of the segment or
// ends by its life. DynamoDB stages nothing: a swap is one transaction.
type segmentDump struct {
	Version  string
	Members  []string
	Meta     store.Meta
	Found    bool
	HasValue bool
}

func dumpOf(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) segmentDump {
	t.Helper()

	version, meta := guardVersionKey(ref), metaKeyOf(ref)

	record, found, err := backend.Meta(ctx, meta)
	require.NoError(t, err)

	value, has, err := backend.Value(ctx, version)
	require.NoError(t, err)

	return segmentDump{
		Members: scanned(ctx, t, backend, ref), Meta: record, Found: found, Version: value, HasValue: has,
	}
}

// seedGuarded gives the segment members, a record, a pending mark and a version key, all written under the lock of
// lockerA, and leaves the lock with lockerA.
func seedGuarded(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	version, meta := guardVersionKey(ref), metaKeyOf(ref)

	add(ctx, t, backend, ref, "seed-1", "seed-2")

	lease := leaseOf(ref, lockerA)

	_, err := backend.WriteMeta(ctx, lease, meta, &store.MetaWrite{
		UpdatedAt: time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC), Layout: ref.Layout, Mode: modeSnapshot,
		Members: seeded, HasMembers: true,
	})
	require.NoError(t, err)

	_, err = backend.SetPending(ctx, lease, meta, "seed-mark")
	require.NoError(t, err)
	require.NoError(t, backend.Announce(ctx, lease, version, "v-seed"))
}

// reservedFor is a reference whose control keys are not members, as the writer builds it.
func reservedFor(ref *store.Ref) *store.Ref {
	version, meta := guardVersionKey(ref), metaKeyOf(ref)
	out := *ref
	out.Reserved = []string{version, meta}

	return &out
}

// holder tells who holds the lock of the segment by trying to renew it for each token: the one that succeeds.
func holder(ctx context.Context, backend store.Store, ref *store.Ref) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, token := range []string{lockerA, lockerB} {
			if backend.Renew(ctx, ref, token, lockTTL) == nil && !yield(token) {
				return
			}
		}
	}
}

// runGuardTable runs the four situations for every mutating method and both layouts.
func runGuardTable(t *testing.T, newStore func(t *testing.T) (store.Store, ExpireFunc)) {
	t.Helper()

	t.Run("every method of the port is in the guard table or lock free by design", func(t *testing.T) {
		t.Parallel()

		guardedMethods(t)

		rows := make([]string, 0, len(guardRows()))
		for _, row := range guardRows() {
			rows = append(rows, row.name)
		}

		slices.Sort(rows)
		assert.Equal(t, mutatingMethods(), rows, "every mutating method has a row")
	})

	for _, layout := range []store.Layout{store.LayoutSet, store.LayoutKeys} {
		for _, row := range guardRows() {
			if row.skipFor == layout {
				continue
			}

			for _, sit := range guardSituations() {
				t.Run(fmt.Sprintf("guard %s %s: %s", layout, row.name, sit.name), func(t *testing.T) {
					t.Parallel()

					backend, expire := newStore(t)
					ctx := t.Context()
					ref := reservedFor(refOf(t, layout))

					sit.run(ctx, t, &guardEnv{backend: backend, expire: expire, ref: ref, row: &row})
				})
			}
		}
	}
}

// guardEnv is what a situation works on.
type guardEnv struct {
	backend store.Store
	expire  ExpireFunc
	ref     *store.Ref
	row     *guardRow
}

type guardSituation struct {
	run  func(ctx context.Context, t *testing.T, env *guardEnv)
	name string
}

func guardSituations() []guardSituation {
	return []guardSituation{
		{name: "the live token is served", run: guardLive},
		{name: "another token is refused while a different writer holds the lock", run: guardForeign},
		{name: "the right token is refused after its lock ended, with nobody else", run: guardExpired},
		{name: "the old token is refused after another writer took over", run: guardTakenOver},
	}
}

func guardLive(ctx context.Context, t *testing.T, env *guardEnv) {
	t.Helper()

	seedGuarded(ctx, t, env.backend, env.ref)

	require.NoError(t, env.row.call(ctx, env.backend, env.ref, lockerA))
}

func guardForeign(ctx context.Context, t *testing.T, env *guardEnv) {
	t.Helper()

	seedGuarded(ctx, t, env.backend, env.ref)

	before := dumpOf(ctx, t, env.backend, env.ref)

	err := env.row.call(ctx, env.backend, env.ref, lockerB)
	require.ErrorIs(t, err, store.ErrLockNotHeld)

	assert.Equal(t, before, dumpOf(ctx, t, env.backend, env.ref), "nothing changed")
	assert.Equal(t, []string{lockerA}, slices.Collect(holder(ctx, env.backend, env.ref)), "the lock is untouched")
}

func guardExpired(ctx context.Context, t *testing.T, env *guardEnv) {
	t.Helper()

	seedGuarded(ctx, t, env.backend, env.ref)
	env.expire(ctx, t, env.ref)

	before := dumpOf(ctx, t, env.backend, env.ref)

	err := env.row.call(ctx, env.backend, env.ref, lockerA)
	require.ErrorIs(t, err, store.ErrLockNotHeld)

	assert.Equal(t, before, dumpOf(ctx, t, env.backend, env.ref), "nothing changed")
	assert.Empty(t, slices.Collect(holder(ctx, env.backend, env.ref)), "no lock was taken by the refused call")
}

func guardTakenOver(ctx context.Context, t *testing.T, env *guardEnv) {
	t.Helper()

	seedGuarded(ctx, t, env.backend, env.ref)
	env.expire(ctx, t, env.ref)

	// the new holder's state: members, record, pending mark and version key, all of its own
	other := leaseOf(env.ref, lockerB)
	version, meta := guardVersionKey(env.ref), metaKeyOf(env.ref)

	held, err := env.backend.Lock(ctx, env.ref, lockerB, lockTTL)
	require.NoError(t, err)
	require.True(t, held)

	_, applied, err := env.backend.Apply(ctx, env.ref, &store.Change{
		Token: lockerB, Batches: [][]string{{"holder-member"}}, TTL: lockTTL,
	})
	require.NoError(t, err)
	require.True(t, applied)

	_, err = env.backend.WriteMeta(ctx, other, meta, &store.MetaWrite{
		UpdatedAt: time.Date(2026, time.December, 10, 9, 0, 0, 0, time.UTC), Layout: env.ref.Layout, Mode: modeLookup,
		Members: seeded + 1, HasMembers: true,
	})
	require.NoError(t, err)

	_, err = env.backend.SetPending(ctx, other, meta, "holder-mark")
	require.NoError(t, err)
	require.NoError(t, env.backend.Announce(ctx, other, version, "v-holder"))

	before := dumpOf(ctx, t, env.backend, env.ref)

	err = env.row.call(ctx, env.backend, env.ref, lockerA)
	require.ErrorIs(t, err, store.ErrLockNotHeld)

	assert.Equal(t, before, dumpOf(ctx, t, env.backend, env.ref), "the holder's state is untouched")
	assert.Equal(t, []string{lockerB}, slices.Collect(holder(ctx, env.backend, env.ref)), "and so is its lock")
}
