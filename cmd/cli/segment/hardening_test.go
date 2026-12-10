package segment_test

import (
	"context"
	"io"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	idsXY       = "x\ny\n"
	opWriteMeta = "WRITEMETA"
)

// cutInput is the ids that a stream gives before it fails.
func cutInput(ids string) io.Reader { return io.MultiReader(strings.NewReader(ids), cutReader{}) }

// runStream runs one command with an input that is a stream.
func runStream(t *testing.T, connect connectFunc, stdin io.Reader, args ...string) *outcome {
	t.Helper()

	var out, errOut strings.Builder

	err := runWith(t.Context(),
		func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return connect(), nil
		}, stdin, files(), &helper.Streams{Stdout: &out, Stderr: &errOut}, args)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

// segState is what a segment holds, as the store port shows it.
type segState struct {
	version    string
	members    []string
	meta       store.Meta
	hasVersion bool
	hasMeta    bool
}

func stateOf(t *testing.T, connect connectFunc, name, versionKey string) segState {
	t.Helper()

	back := connect()
	t.Cleanup(back.Admin.Close)

	var got segState

	got.members = membersOf(t, back.Segments, refOfSegment(name))

	var err error

	got.meta, got.hasMeta, err = back.Segments.Meta(t.Context(), metaKeyOf(name))
	require.NoError(t, err)

	if versionKey != "" {
		got.version, got.hasVersion, err = back.Segments.Value(t.Context(), versionKey)
		require.NoError(t, err)
	}

	token := testsecret.Decode("cHJvYmU=")
	held, err := back.Segments.Lock(t.Context(), refOfSegment(name), token, time.Minute)
	require.NoError(t, err)
	require.True(t, held, "the lock of the segment is released")
	require.NoError(t, back.Segments.Unlock(t.Context(), refOfSegment(name), token))

	return got
}

// TestRun_midInputFailure: an input that gives some ids and then fails changes nothing of a seeded segment (members,
// metadata, pending mark, version key) for import --diff, add --from and remove --from, and the error is the one of the
// input. Such an input that read as the end of input would remove the members that were not read yet.
func TestRun_midInputFailure(t *testing.T) {
	t.Parallel()

	const seeded = "a\nb\nc\nd\n"

	tests := []struct {
		name       string
		segment    string
		versionKey string
		input      string
		args       []string
	}{
		{name: "import --diff of a snapshot set", segment: segSnap, versionKey: snapVers, input: idsAB,
			args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
		{name: "import --diff of a lookup set", segment: segVIP, versionKey: versionKey, input: "a\nx\n",
			args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)},
		{name: "import of a keys layout", segment: segFlags, input: idsAB,
			args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
		{name: "add --from of a snapshot set", segment: segSnap, versionKey: snapVers, input: idsXY,
			args: cmdArgs(cmdAdd, segSnap, flagFrom, "-")},
		{name: "add --from of a keys layout", segment: segFlags, input: idsXY,
			args: cmdArgs(cmdAdd, segFlags, flagFrom, "-")},
		{name: "remove --from of a snapshot set", segment: segSnap, versionKey: snapVers, input: idsAB,
			args: cmdArgs(cmdRemove, segSnap, flagFrom, "-")},
		{name: "remove --from of a lookup set", segment: segVIP, versionKey: versionKey, input: idsAB,
			args: cmdArgs(cmdRemove, segVIP, flagFrom, "-")},
	}

	for _, one := range envs() {
		for _, tt := range tests {
			t.Run(one.name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				connect := one.start(t)

				seed := runOn(t, connect, seeded, cmdArgs(cmdImport, tt.segment, flagFrom, "-", flagDiff)...)
				require.NoError(t, seed.err)

				before := stateOf(t, connect, tt.segment, tt.versionKey)
				require.Equal(t, []string{"a", "b", "c", "d"}, before.members)

				got := runStream(t, connect, cutInput(tt.input), tt.args...)

				require.ErrorIs(t, got.err, errCut)
				assert.Equal(t, helper.ExitFailure, helper.ExitCodeOf(got.err))
				assert.NotRegexp(t, "(added|removed): [1-9]", got.stdout, "the report counts no change")
				assert.Equal(t, before, stateOf(t, connect, tt.segment, tt.versionKey))
			})
		}
	}
}

// TestRun_syncMidInputFailure: a source whose object breaks at its end changes nothing of a seeded segment, and the
// fingerprint of the members that were there stays, so that the next round reads the source again.
func TestRun_syncMidInputFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		segment string
	}{
		{name: "a set", segment: segVIP},
		{name: "a keys layout", segment: segFlags},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
			ref := refOfSegment(tt.segment)
			args := syncArgs(tt.segment, flagDiff)

			keys, err := segmentadmin.ImportKeys(ref.Key, "")
			require.NoError(t, err)

			client.put(keyList, "a\nb\nc\nd\n")
			require.NoError(t, runS3On(t, connect, client, args...).err)

			wantPrint, ok, err := fake.Value(t.Context(), keys.Source)
			require.NoError(t, err)
			require.True(t, ok)

			before := stateOf(t, connect, tt.segment, "")
			callsBefore := len(mem.Calls())

			client.put(keyList, "a\nz\n")
			client.cut[keyList] = true

			got := runS3On(t, connect, client, args...)

			require.ErrorIs(t, got.err, errCut)
			assert.Equal(t, before, stateOf(t, connect, tt.segment, ""))

			gotPrint, _, err := fake.Value(t.Context(), keys.Source)
			require.NoError(t, err)
			assert.Equal(t, wantPrint, gotPrint, "the fingerprint of the members that are there")

			for _, call := range mem.Calls()[callsBefore:] {
				assert.NotRegexp(t, "^(APPLY|REPLACE|ANNOUNCE|WRITEMETA|SETPENDING|CLEARPENDING) ", call)
			}
		})
	}
}

// TestRun_bumpOfALookupSegmentWithoutAVersionKey: nothing for a relay to watch, so bump only repairs the metadata, and
// only when it has something to repair (a pending mark, a record that is missing or unreadable).
func TestRun_bumpOfALookupSegmentWithoutAVersionKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		pending    string
		steps      []step
		wantErr    error
		wantOut    []string
		wantNotOut []string
		wantMeta   store.Meta
	}{
		{
			name:    "a pending mark is cleared and the record counted up",
			pending: "p1",
			steps:   []step{{stdin: idsAB, args: cmdArgs(cmdImport, segFlags, flagFrom, "-")}},
			wantOut: []string{
				"segment: flags\n",
				"meta version: 2\n",
			},
			wantNotOut: []string{"version: v", "\nversion:"},
			wantMeta: store.Meta{
				Version:    2,
				Layout:     store.LayoutKeys,
				Mode:       modeLookup,
				Members:    2,
				HasMembers: true,
			},
		},
		{
			name:     "no record yet is written",
			wantOut:  []string{"segment: flags\nmeta version: 1\n"},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, HasMembers: true},
		},
		{
			name:     "a complete record is not touched",
			steps:    []step{{stdin: "a\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")}},
			wantErr:  segment.ErrLookupBump,
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 1, HasMembers: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

			for _, one := range tt.steps {
				require.NoError(t, runOn(t, connect, one.stdin, one.args...).err)
			}

			if tt.pending != "" {
				mem.Mark(flagsMeta, tt.pending)
			}

			got := runOn(t, connect, "", cmdArgs(cmdBump, segFlags)...)

			if tt.wantErr != nil {
				require.ErrorIs(t, got.err, tt.wantErr)
				assert.Contains(t, got.err.Error(), "LRU TTL", "the message says that cached answers expire")
			} else {
				require.NoError(t, got.err)
			}

			for _, want := range tt.wantOut {
				assert.Contains(t, got.stdout, want)
			}

			for _, not := range tt.wantNotOut {
				assert.NotContains(t, got.stdout, not)
			}

			meta, found, err := mem.Meta(t.Context(), flagsMeta)
			require.NoError(t, err)
			require.True(t, found)

			meta.UpdatedAt = tt.wantMeta.UpdatedAt
			assert.Equal(t, tt.wantMeta, meta)
		})
	}
}

// TestRun_lookupMetadataRecovery: an add to a lookup segment whose metadata could not be written leaves the members
// changed and a pending mark. The same add again has no member to write, but it takes over the mark, records the change
// and clears it: nothing is left for bump to repair.
func TestRun_lookupMetadataRecovery(t *testing.T) {
	t.Parallel()

	mem, fake := segmentstest.NewMemory(), admintest.New()
	connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
	ref := refOfSegment(segFlags)

	mem.FailFrom(opWriteMeta, 1)

	failed := runOn(t, connect, "", cmdArgs(cmdAdd, segFlags, "a", "b")...)
	require.ErrorIs(t, failed.err, segments.ErrMetaNotWritten)
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))
	assert.Empty(t, mem.Hash(flagsMeta)["version"], "no record")
	assert.NotEmpty(t, mem.Hash(flagsMeta)["pending"], "the change is marked as not recorded")

	mem.Heal(opWriteMeta)

	again := runOn(t, connect, "", cmdArgs(cmdAdd, segFlags, "a", "b")...)
	require.NoError(t, again.err)
	assert.Contains(t, again.stdout, "added: 0")

	hash := mem.Hash(flagsMeta)
	assert.Equal(t, "1", hash["version"])
	assert.Equal(t, "2", hash["members"])
	assert.NotContains(t, hash, "pending")

	refused := runOn(t, connect, "", cmdArgs(cmdBump, segFlags)...)
	require.ErrorIs(t, refused.err, segment.ErrLookupBump)
}

// TestRun_swapRecordsTheMetadata: a swap import counts the record up with the true member count, so stat and a later
// diff import never see a lie: the identical diff import after it writes nothing and signals nothing. One server holds
// the members and the record, as it does for the command.
func TestRun_swapRecordsTheMetadata(t *testing.T) {
	t.Parallel()

	assertSwapRecords(t, valkeyConnector(t, admintest.StartStub(t, false).Addr()))
}

// assertSwapRecords runs the rows of TestRun_swapRecordsTheMetadata against the store of a connector.
func assertSwapRecords(t *testing.T, connect connectFunc) {
	t.Helper()

	big := "a\nb\nc\nd\ne\n"

	statOf := func() string {
		got := runOn(t, connect, "", cmdArgs(cmdStat, segSnap)...)
		require.NoError(t, got.err)

		return got.stdout
	}

	signalOf := func() string {
		back := connect()
		t.Cleanup(back.Admin.Close)

		value, _, err := back.Segments.Value(t.Context(), snapVers)
		require.NoError(t, err)

		return value
	}

	require.NoError(t, runOn(t, connect, idsAB, cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)...).err)
	assert.Contains(t, statOf(), "meta members: 2\n")

	swap := runOn(t, connect, big, cmdArgs(cmdImport, segSnap, flagFrom, "-")...)
	require.NoError(t, swap.err)
	assert.Contains(t, swap.stdout, wantSwapped)

	stat := statOf()
	assert.Contains(t, stat, "members: 5\n")
	assert.Contains(t, stat, "meta version: 2\n")
	assert.Contains(t, stat, "meta members: 5\n")
	assert.NotContains(t, stat, "meta pending")

	signal := signalOf()
	require.NotEmpty(t, signal)

	same := runOn(t, connect, big, cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)...)
	require.NoError(t, same.err)
	assert.Contains(t, same.stdout, "added: 0\nremoved: 0\nunchanged: 5\n")
	assert.Equal(t, signal, signalOf(), "no signal")

	stat = statOf()
	assert.Contains(t, stat, "meta version: 2\n", "the record is not written again")
	assert.Contains(t, stat, "meta members: 5\n")
}

// TestRun_dryRunWritesNothing: no command that writes reaches the store, in the writer or in the admin port: no lock,
// no pending mark, no fingerprint, no metadata, no version key.
func TestRun_dryRunWritesNothing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "a swap import", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDry)},
		{name: "a diff import of a set", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff, flagDry)},
		{name: "a diff import of a lookup set", args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff, flagDry)},
		{name: "an import of a keys layout", args: cmdArgs(cmdImport, segFlags, flagFrom, "-", flagDry)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

			got := runOn(t, connect, idsXY, tt.args...)
			require.NoError(t, got.err)
			assert.Contains(t, got.stdout, wantDryRun)

			writers := regexp.MustCompile(`^(LOCK|UNLOCK|APPLY|REPLACE|ANNOUNCE|WRITEMETA|SETPENDING|CLEARPENDING) `)
			admin := regexp.MustCompile(
				`^(SADD|SREM|SETKEYS|SWAP|LOCK|UNLOCK|CLAIM|STAGEADD|EDITSET|COMMIT|UNLINK|SET|DEL|PUT)\b`,
			)

			for _, call := range mem.Calls() {
				assert.NotRegexp(t, writers, call)
			}

			for _, call := range fake.Calls() {
				assert.NotRegexp(t, admin, call)
			}

			assert.Empty(t, fake.Keys(), "no key in the admin store")
		})
	}
}

// TestRun_hints: the failures of the writer say what state the segment is in and what to run next, in CLI terms, with a
// non-zero exit code. The text is exact.
func TestRun_hints(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantLines []string
		name      string
		inject    map[string]int
		args      []string
		seed      []string
		wantCode  int
	}{
		{
			name: "a version key that was not written", inject: map[string]int{"ANNOUNCE": 1},
			args:     cmdArgs(cmdAdd, segSnap, "a"),
			wantCode: helper.ExitTransport,
			wantLines: []string{
				"run: segment: the members were changed, but the version key was not written: " +
					"call Bump: memory store: ANNOUNCE: injected failure",
				"state: the members were changed, but the version key was not written: relays " +
					"have not been told",
				"next: semaphore-cli segment bump --config relay.yaml --segments segments.yaml --segment snap",
			},
		},
		{
			name: "a metadata record that was not written", inject: map[string]int{opWriteMeta: 1},
			args:     cmdArgs(cmdAdd, segFlags, "a"),
			wantCode: helper.ExitTransport,
			wantLines: []string{
				"run: segment: the metadata was not written: repeat the call, or call Bump to " +
					"record a change that was applied: memory store: WRITEMETA: injected failure",
				"state: the metadata record of the segment is not up to date, and the members may " +
					"be changed",
				"next: run the same command again; if the members were changed, run: " +
					"semaphore-cli segment bump --config relay.yaml --segments segments.yaml --segment flags",
			},
		},
		{
			name: "a change that was applied in part", inject: map[string]int{"APPLY": 1},
			args:     cmdArgs(cmdAdd, segFlags, "a"),
			wantCode: helper.ExitTransport,
			wantLines: []string{
				"run: segment: partially or possibly applied: 0 added and 0 removed were " +
					"confirmed: write a batch: memory store: APPLY: injected failure",
				"state: the change was applied in part, or may have been: the segment may hold " +
					"some of the ids",
				"next: run the same command again, it finishes the work",
			},
		},
		{
			name:   "a lock that was not released, and a metadata record that was not written",
			inject: map[string]int{"RELEASE": 1, "UNLOCK": 1, opWriteMeta: 1},
			args:   cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff), seed: []string{"q"},
			wantCode: helper.ExitConflict,
			wantLines: []string{
				"run: segment: set the members: the metadata was not written: repeat the call, or " +
					"call Bump to record a change that was applied: memory store: WRITEMETA: injected " +
					"failure",
				"the members were changed, but the lock of the segment was not released: unlock: " +
					"memory store: UNLOCK: injected failure",
				"state: the metadata record of the segment is not up to date, and the members may " +
					"be changed",
				"next: run the same command again; if the members were changed, run: " +
					"semaphore-cli segment bump --config relay.yaml --segments segments.yaml --segment snap",
				"state: the members were changed, but the lock of the segment was not released: " +
					"it ends by its ttl",
				"next: nothing to repair; another writer is refused until the lock ends " +
					"(semaphore-cli segment stat --config relay.yaml --segments segments.yaml --segment snap shows it)",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

			mem.Seed(refOfSegment(segSnap), tt.seed...)

			for operation, nth := range tt.inject {
				if operation == "RELEASE" { // one failure of the release that follows a swap
					mem.Fail(operation, nth)

					continue
				}

				mem.FailFrom(operation, nth) // every call from the nth: the retries fail too
			}

			got := runOn(t, connect, idsXY, tt.args...)

			require.Error(t, got.err)
			assert.Equal(t, tt.wantCode, helper.ExitCodeOf(got.err))
			assert.Equal(t, strings.Join(tt.wantLines, "\n"), got.err.Error())
		})
	}
}

// TestRun_bumpOfASnapshotSegmentWithoutAVersionKey: relays that follow the metadata version of such a segment pull
// again when it grows, so bump raises it (and creates the record when there is none), prints the note and exits 0.
func TestRun_bumpOfASnapshotSegmentWithoutAVersionKey(t *testing.T) {
	t.Parallel()

	const note = "note: the SDK metadata version was raised; relays that follow it pull again within their " +
		"refresh interval\n"

	tests := []struct {
		name        string
		wantOut     string
		wantVersion string
		steps       []step
	}{
		{
			name:        "a record is counted up",
			steps:       []step{{stdin: "a\n", args: cmdArgs(cmdImport, segNover, flagFrom, "-", flagDiff)}},
			wantOut:     "segment: nover\nmeta version: 2\n" + note,
			wantVersion: "2",
		},
		{
			name:        "no record yet is created",
			wantOut:     "segment: nover\nmeta version: 1\n" + note,
			wantVersion: "1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

			for _, one := range tt.steps {
				require.NoError(t, runOn(t, connect, one.stdin, one.args...).err)
			}

			got := runOn(t, connect, "", cmdArgs(cmdBump, segNover)...)
			require.NoError(t, got.err)
			assert.Equal(t, tt.wantOut, got.stdout)
			assert.Equal(t, tt.wantVersion, mem.Hash("semaphore:segment:{nover}:meta")["version"])
		})
	}
}
