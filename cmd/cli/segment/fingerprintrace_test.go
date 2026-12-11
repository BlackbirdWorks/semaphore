package segment_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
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
	keyOtherFP = "ids/other-fp.txt"
	urlOtherFP = "s3://bkt/" + keyOtherFP
	opReplace  = "REPLACE"
)

// fpShape is one shape of segment and the calls that mark where a writer of it is half way.
type fpShape struct {
	name    string
	segment string
	window  string // the call after which the writer holds its lock and has changed members or marked
	die     string // the call that fails from its first use on, so that the writer stops half way
	diff    bool
	dieNth  int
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
	}
}

// TestRun_syncFingerprintValidity: a fingerprint of a source counts only for the metadata version at which it was
// recorded, and never while a change is pending. Whatever another writer does to the segment after a sync of X (a
// change that finishes, one that dies half way, a late fingerprint written inside its lock window, or an add by a
// writer that keeps no fingerprint), the next sync of X puts X back instead of being skipped.
func TestRun_syncFingerprintValidity(t *testing.T) {
	t.Parallel()

	shapes := []fpShape{
		{name: "lookup set in place", segment: segVIP, diff: true, window: opApply, die: opApply, dieNth: 2},
		{name: "keys layout", segment: segFlags, diff: true, window: opApply, die: opApply, dieNth: 2},
		{name: "snapshot in place", segment: segSnap, diff: true, window: opApply, die: opApply, dieNth: 2},
		{name: "snapshot swap", segment: segSnap, window: opReplace, die: opWriteMeta, dieNth: 1},
	}

	scenarios := []string{"y finishes", "y dies mid change", "y has the late stamp of x in its window", "an add"}
	wantIDs := []string{"a", "b", "d", "e", "f", "g", "h", "i", "j", "k"}

	for _, shape := range shapes {
		for _, scenario := range scenarios {
			t.Run(shape.name+": "+scenario, func(t *testing.T) {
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
				assert.Contains(t, first.stderr, "outcome=changed")
				assert.Contains(t, row.syncX().stderr, "outcome=unchanged", "the fingerprint of x is valid as recorded")

				key, stamp := stampOf(t, row.admin)
				row.scenario(scenario, key, stamp)
				row.mem.Heal(shape.die)

				again := row.syncX()
				require.NoError(t, again.err)
				assert.Contains(t, again.stderr, "outcome=changed", "the sync of x is not skipped")

				ref := refOfSegment(shape.segment)
				members := row.mem.Members(ref) // a swap works in the admin store, an edit in the writer's

				if !shape.diff {
					members = row.admin.Members(ref.Key)
				}

				assert.ElementsMatch(t, wantIDs, members)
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
	assert.Contains(t, first.stderr, "outcome=changed")

	again := row.syncX()
	require.NoError(t, again.err)
	assert.Contains(t, again.stderr, "outcome=changed", "the source is not claimed for members that include zz")
}
