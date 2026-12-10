package segment_test

import (
	"bytes"
	"cmp"
	"context"
	"io"
	"strconv"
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
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const segBare = "bare"

// runShared runs a command against the given stores (the same state for every call).
func runShared(
	t *testing.T, admin *admintest.Fake, mem *segmentstest.Memory, client segment.S3Client, args ...string,
) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	deps := segment.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile: func(name string) ([]byte, error) {
			if body, ok := s3Files()[name]; ok {
				return []byte(body), nil
			}

			return nil, io.ErrUnexpectedEOF
		},
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return &segment.Backend{Admin: admin, Segments: mem}, nil
		},
		NewS3: func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) { return client, nil },
	}

	err := segment.Run(t.Context(), args, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

// TestRun_syncSwapRecordFails: the fingerprint of a round is the last thing that a swap round writes. A round whose
// metadata record failed leaves no fingerprint, so the same command again does the round (it is not skipped) and the
// metadata is then true. A lock that another writer holds is the same.
func TestRun_syncSwapRecordFails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		fail      func(*segmentstest.Memory)
		heal      func(*segmentstest.Memory)
		name      string
		wantLines []string
	}{
		{
			name:    "the metadata write fails",
			fail:    func(mem *segmentstest.Memory) { mem.FailFrom(opWriteMeta, 1) },
			heal:    func(mem *segmentstest.Memory) { mem.Heal(opWriteMeta) },
			wantErr: segments.ErrMetaNotWritten,
			wantLines: []string{
				"state: the metadata record of the segment is not up to date, and the members may be changed",
				"next: run the same command again; if the members were changed, run: semaphore-cli segment bump " +
					"--config s3.yaml --segments segments.yaml --segment vip",
			},
		},
		{
			name: "another writer holds the lock",
			fail: func(mem *segmentstest.Memory) {
				held, err := mem.Lock(context.Background(), refOfSegment(segVIP), "other", time.Hour)
				if err != nil || !held {
					panic("lock not taken")
				}
			},
			heal: func(mem *segmentstest.Memory) {
				_ = mem.Unlock(context.Background(), refOfSegment(segVIP), "other")
			},
			wantErr: segments.ErrWriterRunning,
			wantLines: []string{
				"state: the members and the version key are written, the metadata record is not: another writer " +
					"holds the lock",
				"next: run the same command again when the other writer has ended, it does the round once more",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
			client.put(keyList, "a\nb\n")

			args := append([]string{cmdSync, flagFrom, urlIDs, flagOnce}, s3Common(fileS3)...)

			tt.fail(mem)

			failed := runShared(t, admin, mem, client, args...)
			require.ErrorIs(t, failed.err, tt.wantErr)
			assert.Equal(t, strings.Join(tt.wantLines, "\n"), strings.SplitN(failed.err.Error(), "\n", 2)[1])

			_, found, err := admin.Value(t.Context(), sourceKey)
			require.NoError(t, err)
			assert.False(t, found, "no fingerprint after a round that did not finish")

			tt.heal(mem)

			again := runShared(t, admin, mem, client, args...)
			require.NoError(t, again.err)
			assert.Contains(t, again.stderr, "outcome=changed")
			assert.Equal(t, "1", mem.Hash(vipMeta)["version"])

			fingerprint, found, err := admin.Value(t.Context(), sourceKey)
			require.NoError(t, err)
			assert.True(t, found)
			assert.NotEmpty(t, fingerprint)

			third := runShared(t, admin, mem, client, args...)
			require.NoError(t, third.err)
			assert.Contains(t, third.stderr, "outcome=unchanged")
		})
	}
}

// TestRun_hintsQuoteTheFlags: the flags of a hint command are written so that a POSIX shell reads each value back as
// one word: plain when it holds only safe characters, in single quotes otherwise.
func TestRun_hintsQuoteTheFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		config   string
		wantNext string
	}{
		{
			name: "a plain path", config: "relay.yaml",
			wantNext: "semaphore-cli segment bump --config relay.yaml --segments segments.yaml --segment flags",
		},
		{
			name: "a path with a space", config: "my relay.yaml",
			wantNext: "semaphore-cli segment bump --config 'my relay.yaml' --segments segments.yaml --segment flags",
		},
		{
			name: "a path with a single quote", config: "it's.yaml",
			wantNext: `semaphore-cli segment bump --config 'it'\''s.yaml' --segments segments.yaml --segment flags`,
		},
		{
			name: "a path with a command substitution", config: "$(id).yaml",
			wantNext: "semaphore-cli segment bump --config '$(id).yaml' --segments segments.yaml --segment flags",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			all := files()
			all[tt.config] = bootstrapDoc

			mem, admin := segmentstest.NewMemory(), admintest.New()
			mem.FailFrom(opWriteMeta, 1)

			var out, errOut bytes.Buffer

			err := runWith(t.Context(),
				func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
					return &segment.Backend{Admin: admin, Segments: mem}, nil
				}, strings.NewReader(""), all, &helper.Streams{Stdout: &out, Stderr: &errOut},
				[]string{cmdAdd, "a", flagConfig, tt.config, flagSegments, segmentsFile, flagSegment, segFlags})

			require.ErrorIs(t, err, segments.ErrMetaNotWritten)
			assert.Contains(t, err.Error(),
				"next: run the same command again; if the members were changed, run: "+tt.wantNext)
		})
	}
}

// TestRun_syncSwapFingerprintFails: the fingerprint is written last; when that write fails the members and the metadata
// are done and the error says that the same command does the round once more.
func TestRun_syncSwapFingerprintFails(t *testing.T) {
	t.Parallel()

	admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
	client.put(keyList, "a\nb\n")
	admin.Fail(opSET, 2) // the first SET is the version key of the swap

	args := append([]string{cmdSync, flagFrom, urlIDs, flagOnce}, s3Common(fileS3)...)

	failed := runShared(t, admin, mem, client, args...)
	require.Error(t, failed.err)
	assert.Contains(t, failed.err.Error(), "record the fingerprint")
	assert.Contains(t, failed.err.Error(),
		"state: the members, the version key and the metadata are written, the fingerprint of the source is not\n"+
			"next: run the same command again, it does the round once more")
	assert.Equal(t, "1", mem.Hash(vipMeta)["version"])

	_, found, err := admin.Value(t.Context(), sourceKey)
	require.NoError(t, err)
	assert.False(t, found)
}

// TestRun_swapRecordFailureHint: a swap import whose metadata record fails names the command that repairs the state
// it left, in every state: bump only where bump runs (it refuses a snapshot segment without a version key, and a
// lookup segment without one whose metadata is complete and unmarked), else the same import again. The row runs the
// command that the hint names and checks that the record is then true and no mark is left.
func TestRun_swapRecordFailureHint(t *testing.T) {
	t.Parallel()

	const (
		again     = "next: run the same command again"
		bumpAfter = "; if the members were changed, run: semaphore-cli segment bump --config relay.yaml " +
			"--segments segments.yaml --segment "
		state = "state: the metadata record of the segment is not up to date, and the members may be changed"
	)

	tests := []struct {
		name          string
		segment       string
		wantNext      string
		wantBump      bool
		withRecord    bool
		wantMetaAfter int64
	}{
		{
			name:          "lookup, version key, record present",
			segment:       segVIP,
			withRecord:    true,
			wantBump:      true,
			wantMetaAfter: 2,
		},
		{name: "lookup, version key, no record", segment: segVIP, wantBump: true, wantMetaAfter: 1},
		{
			name:          "lookup, no version key, record present",
			segment:       segBare,
			withRecord:    true,
			wantBump:      true,
			wantMetaAfter: 2,
		},
		{name: "lookup, no version key, no record", segment: segBare, wantBump: true, wantMetaAfter: 1},
		{
			name:          "snapshot, version key, record present",
			segment:       segSnap,
			withRecord:    true,
			wantBump:      true,
			wantMetaAfter: 2,
		},
		{name: "snapshot, version key, no record", segment: segSnap, wantBump: true, wantMetaAfter: 1},
		{
			name:          "snapshot, no version key, record present",
			segment:       segNover,
			withRecord:    true,
			wantBump:      true,
			wantMetaAfter: 2,
		},
		{name: "snapshot, no version key, no record", segment: segNover, wantBump: true, wantMetaAfter: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			connect := func() *segment.Backend { return &segment.Backend{Admin: fake, Segments: mem} }
			metaKey := "semaphore:segment:{" + tt.segment + "}:meta"
			imp := cmdArgs(cmdImport, tt.segment, flagFrom, "-")

			if tt.withRecord {
				require.NoError(t, runOn(t, connect, "a\n", imp...).err)
				require.Equal(t, "1", mem.Hash(metaKey)["version"])
			}

			mem.FailFrom(opWriteMeta, 1)

			failed := runOn(t, connect, "a\nb\n", imp...)
			require.ErrorIs(t, failed.err, segments.ErrMetaNotWritten)

			next := again
			if tt.wantBump {
				next += bumpAfter + tt.segment
			}

			assert.Equal(t, state+"\n"+next, strings.SplitN(failed.err.Error(), "\n", 2)[1])

			mem.Heal(opWriteMeta)

			repair := imp
			stdin := "a\nb\n"

			if tt.wantBump {
				repair, stdin = cmdArgs(cmdBump, tt.segment), ""
			}

			require.NoError(t, runOn(t, connect, stdin, repair...).err, "the command of the hint repairs the state")

			hash := mem.Hash(metaKey)
			assert.NotContains(t, hash, "pending")
			assert.Equal(t, strconv.FormatInt(tt.wantMetaAfter, 10), hash["version"])
		})
	}
}

// TestRun_swapMark: the mark of a swap import is set before the swap, so a process that dies at any point after it
// leaves a mark that a repeat repairs; a swap that provably changed nothing takes its mark away; a mark that cannot be
// set stops the command before anything is written.
func TestRun_swapMark(t *testing.T) {
	t.Parallel()

	const (
		deadID     = "dead-writer-mark"
		markFailed = "run: segment: the pending mark was not set: nothing was written: set pending: memory store: " +
			"SETPENDING: injected failure\nnext: run the same command again"
	)

	tests := []struct {
		wantErr     error
		prepare     func(*admintest.Fake, *segmentstest.Memory)
		name        string
		segment     string
		stdin       string
		wantText    string
		wantMeta    string
		wantMembers []string
		wantCode    int
		wantHas     bool
	}{
		{
			name:    "the mark cannot be set: nothing is written",
			prepare: func(_ *admintest.Fake, mem *segmentstest.Memory) { mem.FailFrom("SETPENDING", 1) },
			stdin:   "a\nb\n", wantErr: segments.ErrNotMarked, wantCode: helper.ExitTransport,
			wantText:    markFailed,
			wantMembers: []string{memberOld},
		},
		{
			name:    "an empty input is refused: no mark is left",
			stdin:   "\n",
			wantErr: segmentadmin.ErrEmptyInput, wantCode: helper.ExitInvalid, wantMembers: []string{memberOld},
		},
		{
			name:    "the lock is held: no mark is left",
			prepare: func(admin *admintest.Fake, _ *segmentstest.Memory) { admin.Put(liveKey+":import:lock", "other") },
			stdin:   "a\n", wantErr: segmentadmin.ErrImportRunning, wantCode: helper.ExitConflict,
			wantMembers: []string{memberOld},
		},
		{
			name:    "no answer from the swap: the mark stays",
			prepare: func(admin *admintest.Fake, _ *segmentstest.Memory) { admin.LoseReply("SWAP", 1, true) },
			stdin:   "a\n", wantErr: segmentadmin.ErrSwapUnknown, wantCode: helper.ExitUnknown,
			wantMembers: []string{"a"}, wantHas: true,
		},
		{
			name:    "the record fails after the swap: the mark stays",
			prepare: func(_ *admintest.Fake, mem *segmentstest.Memory) { mem.FailFrom(opWriteMeta, 1) },
			stdin:   "a\n", wantErr: segments.ErrMetaNotWritten, wantCode: helper.ExitTransport,
			wantMembers: []string{"a"}, wantHas: true,
		},
		{
			name: "lookup without a version key, the mark cannot be set", segment: segBare,
			prepare: func(_ *admintest.Fake, mem *segmentstest.Memory) { mem.FailFrom("SETPENDING", 1) },
			stdin:   "a\n", wantErr: segments.ErrNotMarked, wantCode: helper.ExitTransport,
			wantText:    markFailed,
			wantMembers: []string{memberOld},
		},
		{
			name: "snapshot without a version key, the mark cannot be set", segment: segNover,
			prepare: func(_ *admintest.Fake, mem *segmentstest.Memory) { mem.FailFrom("SETPENDING", 1) },
			stdin:   "a\n", wantErr: segments.ErrNotMarked, wantCode: helper.ExitTransport,
			wantText:    markFailed,
			wantMembers: []string{memberOld},
		},
		{
			name: "snapshot without a version key, the record fails: bump repairs", segment: segNover,
			prepare: func(_ *admintest.Fake, mem *segmentstest.Memory) { mem.FailFrom(opWriteMeta, 1) },
			stdin:   "a\n", wantErr: segments.ErrMetaNotWritten, wantCode: helper.ExitTransport,
			wantMembers: []string{"a"}, wantHas: true,
		},
		{
			name:    "the swap is applied and the version key fails: the mark stays",
			prepare: func(admin *admintest.Fake, _ *segmentstest.Memory) { admin.FailFrom(opSET, 1) },
			stdin:   "a\n", wantErr: segmentadmin.ErrSwapped, wantCode: helper.ExitTransport,
			wantMembers: []string{"a"}, wantHas: true,
		},
		{
			name: "a mark of a dead writer: the swap announces and clears it",
			prepare: func(_ *admintest.Fake, mem *segmentstest.Memory) {
				mem.Mark(vipMeta, deadID)
			},
			stdin: "a\n", wantMembers: []string{"a"}, wantMeta: "1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			seg := cmp.Or(tt.segment, segVIP)
			liveKey := "semaphore:segment:{" + seg + "}"
			metaKey := liveKey + ":meta"

			admin, mem := admintest.New(), segmentstest.NewMemory()
			_, err := admin.SAdd(t.Context(), liveKey, []string{memberOld}, 0)
			require.NoError(t, err)

			if tt.prepare != nil {
				tt.prepare(admin, mem)
			}

			connect := func() *segment.Backend { return &segment.Backend{Admin: admin, Segments: mem} }
			imp := cmdArgs(cmdImport, seg, flagFrom, "-")

			got := runOn(t, connect, tt.stdin, imp...)
			if tt.wantErr != nil {
				require.ErrorIs(t, got.err, tt.wantErr)
				assert.Equal(t, tt.wantCode, helper.ExitCodeOf(got.err))
			} else {
				require.NoError(t, got.err)
			}

			if tt.wantText != "" {
				assert.Equal(t, tt.wantText, got.err.Error())
			}

			assert.Equal(t, tt.wantMembers, admin.Members(liveKey))

			_, has := mem.Hash(metaKey)["pending"]
			assert.Equal(t, tt.wantHas, has)
			assert.Equal(t, tt.wantMeta, mem.Hash(metaKey)["version"])

			if !tt.wantHas {
				return
			}

			// the repeat (the same command, or bump) repairs the state and leaves it clean
			mem.Heal(opWriteMeta)

			require.NoError(t, runOn(t, connect, "", cmdArgs(cmdBump, seg)...).err)
			assert.NotContains(t, mem.Hash(metaKey), "pending")
		})
	}
}

// TestRun_syncFingerprintFenced: another writer that changes the segment after the import recorded its change and
// before the fingerprint is written leaves the fingerprint unwritten (it would describe members that are no longer
// there): the error is the typed one, with the exit code of a conflict, and the same command does the round again.
func TestRun_syncFingerprintFenced(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantVersion string
		extra       []string
	}{
		{name: "swap", wantVersion: "2"},
		{name: "diff", extra: []string{"--diff"}, wantVersion: "2"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()
			client.put(keyList, "a\nb\n")

			done := false

			// the import has released the lock of the writer: another process bumps the segment before the fingerprint
			mem.AfterCall("UNLOCK", func() {
				if done {
					return
				}

				done = true

				bump := runShared(t, admin, mem, client, append([]string{cmdBump}, s3Common(fileS3)...)...)
				assert.NoError(t, bump.err)
			})

			args := append([]string{cmdSync, flagFrom, urlIDs, flagOnce}, tt.extra...)

			got := runShared(t, admin, mem, client, append(args, s3Common(fileS3)...)...)
			require.ErrorIs(t, got.err, segment.ErrFingerprintSuperseded)
			assert.Equal(t, helper.ExitConflict, helper.ExitCodeOf(got.err))
			assert.Equal(t, tt.wantVersion, mem.Hash(vipMeta)["version"])

			_, found, err := admin.Value(t.Context(), sourceKey)
			require.NoError(t, err)
			assert.False(t, found, "the fingerprint of the superseded run is not written")
		})
	}
}
