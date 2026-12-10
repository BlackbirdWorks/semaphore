package segment_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// runS3On runs a command with a source in S3 against a connector.
func runS3On(t *testing.T, connect connectFunc, client segment.S3Client, args ...string) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	all := s3Files()

	deps := segment.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(name string) ([]byte, error) { return []byte(all[name]), nil },
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return connect(), nil
		},
		NewS3: func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) { return client, nil },
	}

	err := segment.Run(t.Context(), args, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

func syncArgs(name string, extra ...string) []string {
	return append([]string{cmdSync, flagFrom, urlIDs, flagOnce, flagConfig, fileS3, flagSegments, segmentsFile,
		flagSegment, name}, extra...)
}

// TestRun_syncDiff: a sync with --diff (and a keys layout segment, which has no swap) writes only the difference, an
// unchanged source writes nothing, and the fingerprint of the source is recorded with the members.
func TestRun_syncDiff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		extra       []string
		wantMembers []string
	}{
		{name: "a set with --diff", segment: segVIP, extra: []string{flagDiff}, wantMembers: []string{"a", "z"}},
		{name: "a keys layout", segment: segFlags, wantMembers: []string{"a", "z"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
			ref := refOfSegment(tt.segment)
			args := syncArgs(tt.segment, tt.extra...)

			client.put(keyList, idsAB)

			first := runS3On(t, connect, client, args...)
			require.NoError(t, first.err)
			assert.Contains(t, first.stderr, "outcome=changed")
			assert.Equal(t, []string{"a", "b"}, mem.Members(ref))

			before := len(mem.Calls())
			second := runS3On(t, connect, client, args...)

			require.NoError(t, second.err)
			assert.Contains(t, second.stderr, "outcome=unchanged")
			assert.Len(t, mem.Calls(), before, "an unchanged source writes nothing")

			client.put(keyList, "a\nz\n")

			third := runS3On(t, connect, client, args...)
			require.NoError(t, third.err)
			assert.Contains(t, third.stderr, "outcome=changed")
			assert.Equal(t, tt.wantMembers, mem.Members(ref))
		})
	}
}

// TestRun_syncDiff_lock: another writer of the segment makes the round a skipped one, as an import lock does.
func TestRun_syncDiff_lock(t *testing.T) {
	t.Parallel()

	mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
	connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
	ref := refOfSegment(segVIP)

	client.put(keyList, "a\n")
	mem.Hold(ref, "other")

	got := runS3On(t, connect, client, syncArgs(segVIP, flagDiff)...)

	require.NoError(t, got.err)
	assert.Contains(t, got.stderr, "outcome=skipped")
	assert.Empty(t, mem.Members(ref))
}

// TestRun_importDiff_fromS3 records the fingerprint of the source, so that a sync after an import finds it unchanged.
func TestRun_importDiff_fromS3(t *testing.T) {
	t.Parallel()

	mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
	connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
	ref := refOfSegment(segVIP)

	client.put(keyList, idsAB)

	imp := runS3On(t, connect, client, cmdImport, flagFrom, urlIDs, flagDiff, flagConfig, fileS3, flagSegments,
		segmentsFile, flagSegment, segVIP)
	require.NoError(t, imp.err)
	assert.Contains(t, imp.stdout, wantAdded2)

	sync := runS3On(t, connect, client, syncArgs(segVIP, flagDiff)...)
	require.NoError(t, sync.err)
	assert.Contains(t, sync.stderr, "outcome=unchanged")
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))

	dry := runS3On(t, connect, client, cmdImport, flagFrom, urlIDs, flagDiff, flagDry, flagConfig, fileS3,
		flagSegments, segmentsFile, flagSegment, segVIP)
	require.NoError(t, dry.err)
	assert.Contains(t, dry.stdout, wantDryRun)
}

// TestRun_importSwap_unchanged pins that an import without --diff of a set snapshot segment is still the atomic swap of
// before: one RENAME, one write of the version key, and the old members are gone.
func TestRun_importSwap_unchanged(t *testing.T) {
	t.Parallel()

	fake := admintest.New()
	_, err := fake.SAdd(t.Context(), snapKey, []string{memberOld, "keep"}, 0)
	require.NoError(t, err)

	mem := segmentstest.NewMemory()
	streams := &helper.Streams{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}}
	connect := connectTo(&segment.Backend{Admin: fake, Segments: mem})

	err = runWith(t.Context(), connect, strings.NewReader("keep\nnew\n"), files(), streams,
		cmdArgs(cmdImport, segSnap, flagFrom, "-"))
	require.NoError(t, err)

	assert.Equal(t, []string{"keep", "new"}, fake.Members(snapKey))
	assert.Equal(
		t,
		[]string{
			"META " + snapMeta, "SETPENDING " + snapMeta, "LOCK snap", "META " + snapMeta, "WRITEMETA " + snapMeta,
			"UNLOCK snap",
		},
		mem.Calls(),
		"the swap does not go through the writer for the members; it marks, records the metadata and writes no version key",
	)

	signals := 0

	for _, call := range fake.Calls() {
		if strings.HasPrefix(call, "SET "+snapVers) {
			signals++
		}
	}

	assert.Equal(t, 1, signals, "one signal")
}

// TestRun_stat shows the metadata that the writer recorded.
func TestRun_stat(t *testing.T) {
	t.Parallel()

	stamp := clocktest.Instant().UTC().Format(time.RFC3339)

	tests := []struct {
		name      string
		pending   string
		wantNot   string
		steps     []step
		wantLines []string
	}{
		{
			name:      "no metadata before a change through the writer",
			wantLines: []string{wantNotExists}, wantNot: "meta",
		},
		{
			name:  "the metadata of the last change",
			steps: []step{{stdin: idsAB, args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)}},
			wantLines: []string{
				"meta version: 1", "meta updatedAt: " + stamp, "meta members: 2", "meta layout: set",
				"meta mode: snapshot",
			},
			wantNot: "meta pending",
		},
		{
			name: "a pending mark", pending: "p1", wantLines: []string{"meta pending: p1"}, wantNot: "meta version",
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
				require.NoError(t, mem.SetPending(t.Context(), snapMeta, tt.pending))
			}

			got := runOn(t, connect, "", cmdArgs(cmdStat, segSnap)...)
			require.NoError(t, got.err)

			for _, want := range tt.wantLines {
				assert.Contains(t, got.stdout, want)
			}

			assert.NotContains(t, got.stdout, tt.wantNot)
		})
	}
}

// TestRun_writeFailures: the exit codes of the failures of the writer.
func TestRun_writeFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		op       string
		args     []string
		wantCode int
	}{
		{
			name: "a version key that cannot be written", op: "ANNOUNCE", args: cmdArgs(cmdAdd, segSnap, "a"),
			wantErr: segments.ErrNotAnnounced, wantCode: helper.ExitTransport,
		},
		{
			name: "a metadata record that cannot be written", op: opWriteMeta, args: cmdArgs(cmdAdd, segFlags, "a"),
			wantErr: segments.ErrMetaNotWritten, wantCode: helper.ExitTransport,
		},
		{
			name: "a lock that cannot be taken", op: "LOCK", args: cmdArgs(cmdRemove, segFlags, "a"),
			wantErr: segmentstest.ErrInjected, wantCode: helper.ExitFailure,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			mem.FailFrom(tt.op, 1)

			got := runOn(
				t,
				func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} },
				"",
				tt.args...)

			require.ErrorIs(t, got.err, tt.wantErr)
			assert.Equal(t, tt.wantCode, helper.ExitCodeOf(got.err))
		})
	}
}

// TestRun_noMemberIdInOutput_writer is the canary test of the commands that go through the writer.
func TestRun_noMemberIdInOutput_writer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		op   string
		args []string
	}{
		{name: "import diff", args: cmdArgs(cmdImport, segFlags, flagFrom, "-", flagDebug)},
		{
			name: "import diff with a failing write",
			op:   "APPLY",
			args: cmdArgs(cmdImport, segFlags, flagFrom, "-", flagDebug),
		},
		{name: "import dry run", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff, flagDry, flagDebug)},
		{name: "add", args: cmdArgs(cmdAdd, segSnap, canary, flagDebug)},
		{name: "remove", args: cmdArgs(cmdRemove, segSnap, canary, flagDebug)},
		{name: "stat", args: cmdArgs(cmdStat, segSnap, flagDebug)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			mem.Seed(refOfSegment(segSnap), canary)
			mem.Seed(refOfSegment(segFlags), canary)

			if tt.op != "" {
				mem.FailFrom(tt.op, 1)
			}

			got := runOn(
				t,
				func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} },
				canary+"\n",
				tt.args...)

			assert.NotContains(t, strings.ToLower(got.all()), strings.ToLower(canary))

			for _, call := range append(mem.Calls(), fake.Calls()...) {
				assert.NotContains(t, strings.ToLower(call), strings.ToLower(canary))
			}
		})
	}
}

// TestRun_writerCommandsFail: the failures that come before or after the writer.
func TestRun_writerCommandsFail(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		metaOp   string
		args     []string
		noStore  bool
		badOut   bool
		wantCode int
	}{
		{name: "bump without a store", args: cmdArgs(cmdBump, segSnap), noStore: true, wantErr: errConnect},
		{name: "add without a store", args: cmdArgs(cmdAdd, segSnap, "a"), noStore: true, wantErr: errConnect},
		{
			name: "bump that cannot take the lock", args: cmdArgs(cmdBump, segSnap), metaOp: "LOCK",
			wantErr: segmentstest.ErrInjected,
		},
		{
			name:    "bump with a result that cannot be written",
			args:    cmdArgs(cmdBump, segSnap),
			badOut:  true,
			wantErr: errWrite,
		},
		{
			name:    "stat with a result that cannot be written",
			args:    cmdArgs(cmdStat, segSnap),
			badOut:  true,
			wantErr: errWrite,
		},
		{
			name: "diff import with a result that cannot be written", args: cmdArgs(cmdImport, segFlags, flagFrom, "-"),
			badOut: true, wantErr: errWrite,
		},
		{
			name: "stat with metadata that cannot be read", args: cmdArgs(cmdStat, segSnap), metaOp: "META",
			wantErr: segmentstest.ErrInjected,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			if tt.metaOp != "" {
				mem.FailFrom(tt.metaOp, 1)
			}

			var backend *segment.Backend
			if !tt.noStore {
				backend = &segment.Backend{Admin: fake, Segments: mem}
			}

			streams := &helper.Streams{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}}
			if tt.badOut {
				streams.Stdout = failingWriter{}
			}

			err := runWith(t.Context(), connectTo(backend), strings.NewReader("a\n"), files(), streams, tt.args)

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// TestRun_importDiff_fingerprintNotRecorded: the members are written, and the failure to record the fingerprint is the
// error of the command, so that a sync never takes the source for imported when it was not recorded.
func TestRun_importDiff_fingerprintNotRecorded(t *testing.T) {
	t.Parallel()

	mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
	connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

	client.put(keyList, "a\n")
	fake.Fail("SET", 1)

	got := runS3On(t, connect, client, cmdImport, flagFrom, urlIDs, flagDiff, flagConfig, fileS3, flagSegments,
		segmentsFile, flagSegment, segVIP)

	require.ErrorIs(t, got.err, admintest.ErrInjected)
	assert.Equal(t, []string{"a"}, mem.Members(refOfSegment(segVIP)))
}

// TestRun_importDiff_noStore: an object source needs the store first, for the connection of the bootstrap file.
func TestRun_importDiff_noStore(t *testing.T) {
	t.Parallel()

	var out, errOut bytes.Buffer

	all := s3Files()
	deps := segment.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(name string) ([]byte, error) { return []byte(all[name]), nil },
		Connect:   connectTo(nil),
	}

	err := segment.Run(t.Context(), []string{cmdImport, flagFrom, urlIDs, flagDiff, flagConfig, fileS3, flagSegments,
		segmentsFile, flagSegment, segVIP}, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	require.ErrorIs(t, err, errConnect)
}

// TestRun_statUnreadableMeta: a metadata hash that cannot be decoded is said, not a failure of stat.
func TestRun_statUnreadableMeta(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	srv.SeedHash(
		snapMeta,
		map[string]string{"version": "1", "updatedAt": "yesterday", "layout": "set", "mode": modeLookup},
	)

	got := runOn(t, valkeyConnector(t, srv.Addr()), "", cmdArgs(cmdStat, segSnap)...)

	require.NoError(t, got.err)
	assert.Contains(t, got.stdout, "meta: unreadable")
}

// TestRun_statKeysLayoutLimit: a keys layout segment is counted up to the scan limit and says that it is a bound.
func TestRun_statKeysLayoutLimit(t *testing.T) {
	t.Parallel()

	fake := admintest.New()
	_, err := fake.SetKeys(t.Context(), []string{flagsKey + "a", flagsKey + "b", flagsKey + "c"})
	require.NoError(t, err)

	got := runOn(t, func() *segment.Backend {
		return &segment.Backend{Admin: fake, Segments: segmentstest.NewMemory()}
	}, "", cmdArgs(cmdStat, segFlags, "--scan-limit", "2")...)

	require.NoError(t, got.err)
	assert.Contains(t, got.stdout, "members: at least 2")
}

// TestRun_importDiff_forgetsTheFingerprint: members that another input changed are not described by the fingerprint of
// the first source, so a sync of that source imports it again, and a failed change leaves no fingerprint either.
func TestRun_importDiff_forgetsTheFingerprint(t *testing.T) {
	t.Parallel()

	mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
	connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
	ref := refOfSegment(segVIP)

	client.put(keyList, "a\nb\n")

	args := syncArgs(segVIP, flagDiff)
	require.NoError(t, runS3On(t, connect, client, args...).err)

	local := runOn(t, connect, "x\n", cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)...)
	require.NoError(t, local.err)
	assert.Equal(t, []string{"x"}, mem.Members(ref))

	again := runS3On(t, connect, client, args...)
	require.NoError(t, again.err)
	assert.Contains(t, again.stderr, "outcome=changed")
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))

	mem.FailFrom("APPLY", 1)

	failed := runOn(t, connect, "q\n", cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)...)
	require.Error(t, failed.err)

	mem.Heal("APPLY")

	repaired := runS3On(t, connect, client, args...)
	require.NoError(t, repaired.err)
	assert.Contains(t, repaired.stderr, "outcome=changed")
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))
}

// TestRun_diffRefusesANegativeBatchSize: as the swap import does.
func TestRun_diffRefusesANegativeBatchSize(t *testing.T) {
	t.Parallel()

	mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
	connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

	client.put(keyList, "a\n")

	sync := runS3On(t, connect, client, syncArgs(segVIP, flagDiff, "--batch-size=-1")...)
	require.ErrorIs(t, sync.err, segmentadmin.ErrBadOptions)
	assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(sync.err))

	imp := runOn(t, connect, "a\n", cmdArgs(cmdImport, segFlags, flagFrom, "-", "--batch-size=-1")...)
	require.ErrorIs(t, imp.err, segmentadmin.ErrBadOptions)
	assert.Empty(t, mem.Members(refOfSegment(segFlags)))
}

// TestRun_importDiff_unchangedKeepsFingerprint: a difference import whose input equals the members writes no member
// and leaves the fingerprint of the last S3 round as it was (a local file has none to write), so that the next sync
// finds the source unchanged; an input that differs removes it, because it no longer describes the members.
func TestRun_importDiff_unchangedKeepsFingerprint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		stdin           string
		wantFingerprint bool
	}{
		{name: "the same ids", stdin: idsAB, wantFingerprint: true},
		{name: "the same ids in another order", stdin: "b\na\n", wantFingerprint: true},
		{name: "another list", stdin: "a\nc\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake, client := segmentstest.NewMemory(), admintest.New(), newFakeS3()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }

			client.put(keyList, idsAB)
			require.NoError(t, runS3On(t, connect, client, syncArgs(segVIP, flagDiff)...).err)

			before, found, err := fake.Value(t.Context(), sourceKey)
			require.NoError(t, err)
			require.True(t, found)

			got := runOn(t, connect, tt.stdin, cmdArgs(cmdImport, segVIP, flagDiff, flagFrom, "-")...)
			require.NoError(t, got.err)

			after, found, err := fake.Value(t.Context(), sourceKey)
			require.NoError(t, err)
			assert.Equal(t, tt.wantFingerprint, found)

			if tt.wantFingerprint {
				assert.Equal(t, before, after)
			}
		})
	}
}
