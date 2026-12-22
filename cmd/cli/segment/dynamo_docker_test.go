//go:build docker

package segment_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// emulatorWorld is a table on the emulator and the way to run the commands against it with the real connector.
type emulatorWorld struct {
	client *dynamodb.Client
	s3     *fakeS3
	files  map[string]string
	table  string
}

func newEmulatorWorld(t *testing.T) *emulatorWorld {
	t.Helper()

	srv, err := gopherstack.StartIsolated(t.Context())
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = srv.Terminate() })

	client, table := srv.CreateSegmentTable(t, "cli")

	boot := "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: " + gopherstack.Region +
		"\n    endpoint: " + srv.Endpoint + "\n    table: " + table + "\n" +
		"    credentials: {type: static, accessKeyId: {fromEnv: DDB_AK}, secretAccessKey: {fromEnv: DDB_SK}}\n" +
		"  src: {type: s3, region: us-east-1, bucket: bkt}\n"

	return &emulatorWorld{
		client: client, table: table, s3: newFakeS3(),
		files: map[string]string{ddbBootFile: boot, ddbSegFile: ddbSegments},
	}
}

func (w *emulatorWorld) run(t *testing.T, stdin string, args ...string) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	env := map[string]string{"DDB_AK": gopherstack.AccessKey, "DDB_SK": gopherstack.SecretKey}

	deps := segment.Deps{
		LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
		ReadFile: func(name string) ([]byte, error) {
			if body, ok := w.files[name]; ok {
				return []byte(body), nil
			}

			return nil, io.ErrUnexpectedEOF
		},
		Stdin:   strings.NewReader(stdin),
		Connect: segment.NewConnector(),
		NewS3:   func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) { return w.s3, nil },
	}

	full := append(append([]string{}, args...), "--config", ddbBootFile, "--segments", ddbSegFile)
	err := segment.Run(t.Context(), full, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

// items counts the items of the table, and reads the metadata version of a segment.
func (w *emulatorWorld) items(t *testing.T) int {
	t.Helper()

	out, err := w.client.Scan(
		t.Context(),
		&dynamodb.ScanInput{TableName: aws.String(w.table), ConsistentRead: aws.Bool(true)},
	)
	require.NoError(t, err)

	return len(out.Items)
}

func (w *emulatorWorld) attr(t *testing.T, name, sortKey, attr string) string {
	t.Helper()

	out, err := w.client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(w.table), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(name)},
			dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: sortKey},
		},
	})
	require.NoError(t, err)

	switch val := out.Item[attr].(type) {
	case *types.AttributeValueMemberN:
		return val.Value
	case *types.AttributeValueMemberS:
		return val.Value
	}

	return ""
}

// The commands against a real table through the connection factory of the relay: the members and the version are what
// the relay reads, a dry run writes nothing, and a sync stamps the fingerprint where the next round reads it.
func TestDocker_dynamoCommands(t *testing.T) {
	t.Parallel()

	for _, seg := range []string{ddbSnap, ddbKeys} {
		t.Run(seg, func(t *testing.T) {
			t.Parallel()

			world := newEmulatorWorld(t)

			for _, args := range [][]string{{cmdAdd, "a", "b", "c"}, {cmdRemove, "c"}} {
				got := world.run(t, "", append(args, flagSegment, seg)...)
				require.NoError(t, got.err)
			}

			assert.Equal(t, "2", world.attr(t, seg, dynamoproto.SKMeta, "version"))

			stat := world.run(t, "", "stat", flagSegment, seg)
			require.NoError(t, stat.err)
			assert.Contains(t, stat.stdout, "members: 2")
			assert.Contains(t, stat.stdout, "meta version: 2")

			// a dry run writes nothing: the items and the version stay
			before := world.items(t)
			dry := world.run(t, "z\n", "import", "--dry-run", flagFrom, "-", flagSegment, seg)
			require.NoError(t, dry.err)
			assert.Contains(t, dry.stdout, "dry run: nothing written")
			assert.Equal(t, before, world.items(t))
			assert.Equal(t, "2", world.attr(t, seg, dynamoproto.SKMeta, "version"))

			imp := world.run(t, "b\nz\n", "import", "--diff", flagFrom, "-", flagSegment, seg)
			require.NoError(t, imp.err)
			assert.Contains(t, imp.stdout, "added: 1")
			assert.Contains(t, imp.stdout, "removed: 1")
			assert.Equal(t, "3", world.attr(t, seg, dynamoproto.SKMeta, "version"))

			bump := world.run(t, "", "bump", flagSegment, seg)
			if seg == ddbSnap {
				require.NoError(t, bump.err)
				assert.Equal(t, "4", world.attr(t, seg, dynamoproto.SKMeta, "version"))
			}
		})
	}
}

// A sync round stamps the fingerprint with the version of its own record, and skips the next round while nothing
// changed.
func TestDocker_dynamoSync(t *testing.T) {
	t.Parallel()

	world := newEmulatorWorld(t)
	world.s3.put("ids/list.txt", "a\nb\n")

	args := []string{cmdSync, flagOnce, flagFrom, ddbListURL, flagSegment, ddbSnap}

	require.NoError(t, world.run(t, "", args...).err)

	stamp := world.attr(t, ddbSnap, dynamoproto.SKFingerprint, dynamoproto.AttrFingerprint)
	assert.Contains(t, stamp, "|1|")

	before := gets(world.s3)

	require.NoError(t, world.run(t, "", args...).err)
	assert.Equal(t, before, gets(world.s3), "the unchanged source is not read again")

	require.NoError(t, world.run(t, "", cmdAdd, "extra", flagSegment, ddbSnap).err)
	require.NoError(t, world.run(t, "", args...).err)
	assert.Greater(t, gets(world.s3), before, "a change by a writer makes the stamp stale")
	assert.Equal(t, "3", world.attr(t, ddbSnap, dynamoproto.SKMeta, "version"))
}
