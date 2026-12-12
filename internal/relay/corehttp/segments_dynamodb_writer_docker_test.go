//go:build docker

package corehttp_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// ddbWriterFlags names the flag that each segment of the writer rows is behind.
const (
	ddbFlagKeys = "f-keys"
	ddbFlagSet  = "f-set"
	ddbFlagSnap = "f-snap"
)

func ddbWriterFlags() map[string]string {
	return map[string]string{ddbFlagKeys: ddbKeysSeg, ddbFlagSet: ddbSetSeg, ddbFlagSnap: ddbSnapSeg}
}

// ddbWriterRig is a relay that serves the table that the SDK writer changes.
type ddbWriterRig struct {
	rig    *v2
	tbl    *ddbTable
	backed *dynamodbstore.Store
	writer *segments.Writer
}

func newDDBWriterRig(t *testing.T) *ddbWriterRig {
	t.Helper()

	tbl := newDDBTable(t)

	for flag, seg := range ddbWriterFlags() {
		tbl.putFlag(t, flag, seg)
	}

	backend, err := dynamodbstore.New(tbl.client, tbl.name)
	require.NoError(t, err)

	writer, err := segments.New(backend, []segments.Definition{
		{Name: ddbKeysSeg, Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
		{Name: ddbSetSeg, Mode: segments.ModeLookup, Layout: segments.LayoutSet},
		{Name: ddbSnapSeg, Mode: segments.ModeSnapshot, Layout: segments.LayoutSet},
	})
	require.NoError(t, err)

	for _, seg := range []string{ddbKeysSeg, ddbSetSeg, ddbSnapSeg} {
		_, err = writer.Set(t.Context(), seg, []string{ddbMemberA})
		require.NoError(t, err)
	}

	env := map[string]string{ddbEnvAK: gopherstack.AccessKey, ddbEnvSK: gopherstack.SecretKey}

	rig := newV2With(t, &v2Options{
		connections: "  " + ddbConn + ":\n    type: dynamodb\n    region: " + gopherstack.Region + "\n    endpoint: " +
			tbl.endpoint + "\n    table: " + tbl.name + "\n    consistentRead: true\n" +
			"    timeouts: {request: 5s}\n    retry: {maxAttempts: 3}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: E2E_DDB_AK}, secretAccessKey: {fromEnv: E2E_DDB_SK}}\n",
		secrets: bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		}},
		extra: resolverSection, cold: true,
	})
	rig.flagLines = []string{"{connection: " + ddbConn + ", key: " + ddbFlagFile + ".json}"}
	rig.sets = valkeyRigSets()
	rig.sets[0].Sources = nil
	rig.segments = map[string][]byte{segObjectName: []byte(ddbSegmentsYAML)}

	rig.publish(t)
	rig.poll(t)

	return &ddbWriterRig{rig: rig, tbl: tbl, backed: backend, writer: writer}
}

// await waits for the relay to answer as wanted: the answer changes within the metadata interval.
func (d *ddbWriterRig) await(t *testing.T, flag, key string, want bool, msg string) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, evalErr := tryEval(d.rig, flag, key)
		if !assert.NoError(collect, evalErr, msg) {
			return
		}

		assert.Equal(collect, want, isMember(got), "%s: %+v", msg, got)
	}, sdkMetaWait, poll, msg)
}

// version is the metadata version of a segment as the table holds it.
func (d *ddbWriterRig) version(t *testing.T, name string) int64 {
	t.Helper()

	meta, found, err := d.backed.Meta(t.Context(), redisproto.MetaKey("", name))
	require.NoError(t, err)
	require.True(t, found, name)

	return meta.Version
}

// The SDK writer over the DynamoDB adapter changes a keys lookup segment (with its LRU), a set lookup segment and a set
// snapshot segment, and the relay answers differently within one metadata interval with no step on the relay side. A
// call that changes nothing raises no version.
func TestE2E_DynamoDBWriterChangesReachTheRelay(t *testing.T) {
	t.Parallel()

	env := newDDBWriterRig(t)

	for flag := range ddbWriterFlags() {
		env.await(t, flag, ddbMemberA, true, flag+": a member")
		env.await(t, flag, ddbMemberB, false, flag+": a non-member (cached for the lookups)")
	}

	before := map[string]int64{}

	for _, seg := range []string{ddbKeysSeg, ddbSetSeg, ddbSnapSeg} {
		before[seg] = env.version(t, seg)
	}

	// no change: the same members again
	for _, seg := range []string{ddbKeysSeg, ddbSetSeg, ddbSnapSeg} {
		rep, err := env.writer.Set(t.Context(), seg, []string{ddbMemberA})
		require.NoError(t, err)
		assert.Zero(t, rep.Added+rep.Removed, seg)
		assert.Equal(t, before[seg], env.version(t, seg), "%s: a call that changed nothing raised the version", seg)
	}

	// a change of each: bob joins, and alice leaves the lookup segments (the sets keep one member: see the last row)
	for _, seg := range []string{ddbKeysSeg, ddbSetSeg, ddbSnapSeg} {
		_, err := env.writer.Add(t.Context(), seg, []string{ddbMemberB})
		require.NoError(t, err)
		assert.Equal(t, before[seg]+1, env.version(t, seg), "%s: one raise for the changing call", seg)
	}

	for _, seg := range []string{ddbKeysSeg, ddbSetSeg} {
		rep, err := env.writer.Remove(t.Context(), seg, []string{ddbMemberA})
		require.NoError(t, err)
		assert.Equal(t, int64(1), rep.Removed, seg)
	}

	for flag := range ddbWriterFlags() {
		env.await(t, flag, ddbMemberB, true, flag+": the added member")
	}

	env.await(t, ddbFlagKeys, ddbMemberA, false, "the removed member of the keys segment")
	env.await(t, ddbFlagSet, ddbMemberA, false, "the removed member of the set segment")
	env.await(t, ddbFlagSnap, ddbMemberA, true, "the snapshot segment kept its first member")
}

// A set segment that has lost its last member answers "not a member", with no error. The service deletes the attribute
// of the set with its last element and leaves the item; the writer's own DELETE of the last element does it here (the
// emulator refused that DELETE until gopherstack 1.10.2, https://github.com/BlackbirdWorks/gopherstack/issues/2576).
func TestE2E_DynamoDBWriterEmptiedSetAnswersNotAMember(t *testing.T) {
	t.Parallel()

	env := newDDBWriterRig(t)

	env.await(t, ddbFlagSet, ddbMemberA, true, "a member before")

	rep, err := env.writer.Remove(t.Context(), ddbSetSeg, []string{ddbMemberA, ddbMemberB})
	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Removed, "the only member")

	got, err := env.tbl.client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName:      aws.String(env.tbl.name),
		Key:            ddbKey(dynamoproto.MetaPK(ddbSetSeg), dynamoproto.SKSet),
		ConsistentRead: aws.Bool(true),
	})
	require.NoError(t, err)
	assert.NotContains(t, got.Item, dynamoproto.AttrIDs, "the service removed the attribute with the last element")

	env.await(t, ddbFlagSet, ddbMemberA, false, "no member left")
}
