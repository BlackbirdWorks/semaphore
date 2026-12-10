package segment_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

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
