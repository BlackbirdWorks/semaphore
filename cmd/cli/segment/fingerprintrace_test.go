package segment_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// stampOf returns the stored fingerprint of a source: the one key that ends in the import source suffix.
func stampOf(t *testing.T, admin *admintest.Fake) (string, string) {
	t.Helper()

	for _, name := range admin.Keys() {
		if !strings.HasSuffix(name, ":import:source") {
			continue
		}

		value, found, err := admin.Value(t.Context(), name)
		require.NoError(t, err)
		require.True(t, found)

		return name, value
	}

	require.Fail(t, "no fingerprint is stored")

	return "", ""
}

const (
	outcomeChanged   = "outcome=changed"
	outcomeUnchanged = "outcome=unchanged"
	keyOtherFP       = "ids/other-fp.txt"
	urlOtherFP       = "s3://bkt/" + keyOtherFP
	opReplace        = "REPLACE"
)

// fpShape is one shape of segment and the calls that mark where a writer of it is half way.
type fpShape struct {
	name    string
	segment string
	window  string // the call after which the writer holds its lock and has changed members or marked
	die     string // the call that fails from its first use on, so that the writer stops half way
	dieNth  int
	diff    bool
	// noBump is a segment that bump refuses (a lookup segment with no version key and complete metadata).
	noBump bool
}

// fpRow is the state of one row: the doubles and the commands of the two writers.
type fpRow struct {
	t      *testing.T
	admin  *admintest.Fake
	mem    *segmentstest.Memory
	client *fakeS3
	shape  fpShape
}

func (r *fpRow) run(args ...string) *outcome {
	flags := []string{flagConfig, fileS3, flagSegments, segmentsFile, flagSegment, r.shape.segment}

	return runShared(r.t, r.admin, r.mem, r.client, slices.Concat(args, flags)...)
}

// syncX is a sync of source X, importY an import of another source Y.
func (r *fpRow) syncX() *outcome { return r.run(r.withDiff(cmdSync, flagFrom, urlIDs, flagOnce)...) }

func (r *fpRow) importY() *outcome { return r.run(r.withDiff(cmdImport, flagFrom, urlOtherFP)...) }

func (r *fpRow) withDiff(args ...string) []string {
	if r.shape.diff {
		return append(args, flagDiff)
	}

	return args
}

// scenario is what the other writer Y does after a sync of X.
func (r *fpRow) scenario(name, key, stamp string) {
	switch name {
	case "y finishes":
		require.NoError(r.t, r.importY().err)
	case "y dies mid change":
		r.mem.FailFrom(r.shape.die, r.shape.dieNth)
		require.Error(r.t, r.importY().err)
	case "y has the late stamp of x in its window":
		r.mem.AfterCall(r.shape.window, func() { assert.NoError(r.t, r.admin.SetValue(r.t.Context(), key, stamp)) })
		r.mem.FailFrom(r.shape.die, r.shape.dieNth)
		require.Error(r.t, r.importY().err)
	case "an add":
		require.NoError(r.t, r.run(cmdAdd, "zz").err)
	case "a hand edit":
		r.handEdit()
	case "a hand edit and a bump":
		r.handEdit()
		require.NoError(r.t, r.run(cmdBump).err)
	}
}

// handEdit adds a member as an operator does with redis-cli: no version, no metadata, no signal.
func (r *fpRow) handEdit() {
	ref := refOfSegment(r.shape.segment)

	if r.shape.diff {
		r.mem.Seed(ref, "zz")

		return
	}

	_, err := r.admin.Seed(r.t.Context(), ref.Key, []string{"zz"}, 0)
	require.NoError(r.t, err)
}

// TestRun_syncFingerprintValidity: a fingerprint of a source counts only for the metadata version at which it was
// recorded, and never while a change is pending. Whatever another writer does to the segment after a sync of X (a
// change that finishes, one that dies half way, a late fingerprint written inside its lock window, or an add by a
// writer that keeps no fingerprint), the next sync of X puts X back instead of being skipped.
func TestRun_syncFingerprintValidity(t *testing.T) {
	t.Parallel()

	shapes := []fpShape{
		{name: "lookup set in place", segment: segVIP, diff: true, window: opApply, die: opApply, dieNth: 2},
		{name: "keys layout", segment: segFlags, diff: true, window: opApply, die: opApply, dieNth: 2, noBump: true},
		{name: "snapshot in place", segment: segSnap, diff: true, window: opApply, die: opApply, dieNth: 2},
		{name: "snapshot swap", segment: segSnap, window: opReplace, die: opWriteMeta, dieNth: 1},
	}

	wantIDs := []string{"a", "b", "d", "e", "f", "g", "h", "i", "j", "k"}

	// wantOutcome is the outcome of the sync of X that follows. A hand edit that nobody announces is the one case that
	// is not seen: the version did not move, so the fingerprint still stands (a bump announces it).
	scenarios := []struct {
		name        string
		wantOutcome string
		wantIDs     []string
		bump        bool
	}{
		{name: "y finishes", wantOutcome: outcomeChanged, wantIDs: wantIDs},
		{name: "y dies mid change", wantOutcome: outcomeChanged, wantIDs: wantIDs},
		{name: "y has the late stamp of x in its window", wantOutcome: outcomeChanged, wantIDs: wantIDs},
		{name: "an add", wantOutcome: outcomeChanged, wantIDs: wantIDs},
		{name: "a hand edit and a bump", wantOutcome: outcomeChanged, wantIDs: wantIDs, bump: true},
		{name: "a hand edit", wantOutcome: outcomeUnchanged, wantIDs: append(slices.Clone(wantIDs), "zz")},
	}

	for _, shape := range shapes {
		for _, scenario := range scenarios {
			if scenario.bump && shape.noBump {
				continue // bump refuses the segment: nothing announces the edit
			}

			t.Run(shape.name+": "+scenario.name, func(t *testing.T) {
				t.Parallel()

				row := &fpRow{
					admin:  admintest.New(),
					mem:    segmentstest.NewMemory(),
					client: newFakeS3(),
					shape:  shape,
					t:      t,
				}
				row.client.put(keyList, "a\nb\nd\ne\nf\ng\nh\ni\nj\nk\n") // two of ten change: below the swap share
				row.client.put(keyOtherFP, "a\nc\nd\ne\nf\ng\nh\ni\nj\nk\n")

				first := row.syncX()
				require.NoError(t, first.err)
				assert.Contains(t, first.stderr, outcomeChanged)
				assert.Contains(t, row.syncX().stderr, outcomeUnchanged, "the fingerprint of x is valid as recorded")

				key, stamp := stampOf(t, row.admin)
				row.scenario(scenario.name, key, stamp)
				row.mem.Heal(shape.die)

				again := row.syncX()
				require.NoError(t, again.err)
				assert.Contains(t, again.stderr, scenario.wantOutcome, "the sync of x after: "+scenario.name)

				ref := refOfSegment(shape.segment)
				members := row.mem.Members(ref) // a swap works in the admin store, an edit in the writer's

				if !shape.diff {
					members = row.admin.Members(ref.Key)
				}

				assert.ElementsMatch(t, scenario.wantIDs, members)
			})
		}
	}
}

// TestRun_syncFingerprintAdopted: the swap has released its lock and another writer adds an id, whose own record fails
// and leaves its pending mark. The record of the swap then ends that mark, so the version it returns covers the other
// writer's change as well: the fingerprint of the source is not stored, and the next sync does its work again.
func TestRun_syncFingerprintAdopted(t *testing.T) {
	t.Parallel()

	row := &fpRow{
		t: t, admin: admintest.New(), mem: segmentstest.NewMemory(), client: newFakeS3(),
		shape: fpShape{segment: segSnap},
	}
	row.client.put(keyList, "a\nb\n")

	done := false

	row.mem.AfterCall("UNLOCK", func() { // the import has recorded and released the lock of the writer
		if done {
			return
		}

		done = true

		row.mem.Fail(opWriteMeta, 1)
		assert.Error(t, row.run(cmdAdd, "zz").err)
	})

	first := row.syncX()
	require.NoError(t, first.err)
	assert.Contains(t, first.stderr, outcomeChanged)

	again := row.syncX()
	require.NoError(t, again.err)
	assert.Contains(t, again.stderr, outcomeChanged, "the source is not claimed for members that include zz")
}

// lostShapes are the shapes of segment for which the store can lose its data and its metadata.
func lostShapes() []fpShape {
	return []fpShape{
		{name: "lookup set in place", segment: segVIP, diff: true},
		{name: "keys layout", segment: segFlags, diff: true},
		{name: "snapshot in place", segment: segSnap, diff: true},
		{name: "snapshot swap", segment: segSnap},
	}
}

// TestRun_syncFingerprintStoreLost: the data and the metadata of a segment are gone (deleted by hand, expired, a store
// that was restored from an older copy) and the fingerprint of the source is still there. The next sync of the same
// source writes the members again; it is not skipped as unchanged.
func TestRun_syncFingerprintStoreLost(t *testing.T) {
	t.Parallel()

	shapes := lostShapes()

	wantIDs := []string{"a", "b", "d", "e", "f", "g", "h", "i", "j", "k"}

	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			t.Parallel()

			row := &fpRow{
				admin: admintest.New(), mem: segmentstest.NewMemory(), client: newFakeS3(), shape: shape, t: t,
			}
			row.client.put(keyList, "a\nb\nd\ne\nf\ng\nh\ni\nj\nk\n")

			require.NoError(t, row.syncX().err)
			assert.Contains(t, row.syncX().stderr, outcomeUnchanged, "the fingerprint of x is valid as recorded")

			ref := refOfSegment(shape.segment)
			_, _ = stampOf(t, row.admin) // the fingerprint is there and stays

			row.mem = segmentstest.NewMemory() // the data and the metadata of the writer's store are gone

			if !shape.diff {
				row.admin.Delete(ref.Key) // and the set of the swap
			}

			again := row.syncX()
			require.NoError(t, again.err)
			assert.Contains(t, again.stderr, outcomeChanged, "the sync of x writes the members again")

			members := row.mem.Members(ref)
			if !shape.diff {
				members = row.admin.Members(ref.Key)
			}

			assert.ElementsMatch(t, wantIDs, members)
		})
	}
}

// TestRun_syncFingerprintStoreRebuilt: the data and the metadata of a segment are gone and another writer builds the
// segment again, so that its metadata counts up to the same version number as the one the stamp was recorded at. The
// record is a new one with another epoch: the stamp of the old record does not match it, and the next sync of the
// source writes its members instead of being skipped.
func TestRun_syncFingerprintStoreRebuilt(t *testing.T) {
	t.Parallel()

	shapes := lostShapes()

	wantIDs := []string{"a", "b", "d", "e", "f", "g", "h", "i", "j", "k"}

	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			t.Parallel()

			row := &fpRow{
				admin: admintest.New(), mem: segmentstest.NewMemory(), client: newFakeS3(), shape: shape, t: t,
			}
			row.client.put(keyList, "a\nb\nd\ne\nf\ng\nh\ni\nj\nk\n")

			require.NoError(t, row.syncX().err)

			ref := refOfSegment(shape.segment)
			_, before := stampOf(t, row.admin)

			row.mem = segmentstest.NewMemory() // the data and the metadata of the writer's store are gone

			if !shape.diff {
				row.admin.Delete(ref.Key) // and the set of the swap
			}

			require.NoError(t, row.run(cmdAdd, "zz").err) // another writer builds the segment again

			meta, found, err := row.mem.Meta(t.Context(), metaKeyOf(shape.segment))
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, int64(1), meta.Version, "the new record counts up to the version that the stamp holds")
			assert.NotContains(t, before, meta.Epoch, "the new record has an identity of its own")

			again := row.syncX()
			require.NoError(t, again.err)
			assert.Contains(t, again.stderr, outcomeChanged, "the sync of x writes the members again")

			members := row.mem.Members(ref)
			if !shape.diff {
				members = row.admin.Members(ref.Key)
			}

			assert.ElementsMatch(t, wantIDs, members)
			assert.Contains(t, row.syncX().stderr, outcomeUnchanged, "the stamp of the new record is valid")
		})
	}
}

// TestRun_syncFingerprintUpgrade: the store holds what a writer of the release before the epoch left: a record with no
// epoch and a stamp of the form version|fingerprint. The first sync imports and records a stamp with the epoch of the
// record, which it has written; the second skips.
func TestRun_syncFingerprintUpgrade(t *testing.T) {
	t.Parallel()

	wantIDs := []string{"a", "b", "d", "e", "f", "g", "h", "i", "j", "k"}

	for _, shape := range lostShapes() {
		t.Run(shape.name, func(t *testing.T) {
			t.Parallel()

			row := &fpRow{
				admin: admintest.New(), mem: segmentstest.NewMemory(), client: newFakeS3(), shape: shape, t: t,
			}
			row.client.put(keyList, "a\nb\nd\ne\nf\ng\nh\ni\nj\nk\n")

			require.NoError(t, row.syncX().err)

			ref := refOfSegment(shape.segment)
			metaKey := metaKeyOf(shape.segment)
			stampKey, stamp := stampOf(t, row.admin)

			parts := strings.SplitN(stamp, "|", 3)
			require.Len(t, parts, 3, "the stamp is epoch|version|fingerprint")

			written, found, err := row.mem.Meta(t.Context(), metaKey)
			require.NoError(t, err)
			require.True(t, found)

			// what the old release left: the record without an epoch, at version one, and the old stamp
			row.mem.Wipe(ref, metaKey)
			row.mem.PlantMeta(metaKey, &store.MetaWrite{
				UpdatedAt: written.UpdatedAt, Layout: written.Layout, Mode: written.Mode,
			})
			row.admin.Put(stampKey, "1|"+parts[2])

			first := row.syncX()
			require.NoError(t, first.err)
			assert.Contains(t, first.stderr, outcomeChanged, "the first sync after the upgrade imports")

			meta, found, err := row.mem.Meta(t.Context(), metaKey)
			require.NoError(t, err)
			require.True(t, found)
			assert.NotEmpty(t, meta.Epoch, "that import set the epoch")

			_, now := stampOf(t, row.admin)
			assert.True(t, strings.HasPrefix(now, meta.Epoch+"|"), "the stamp names the epoch of the record")

			assert.Contains(t, row.syncX().stderr, outcomeUnchanged, "the second sync skips")

			members := row.mem.Members(ref)
			if !shape.diff {
				members = row.admin.Members(ref.Key)
			}

			assert.ElementsMatch(t, wantIDs, members)
		})
	}
}
