//go:build docker

package corehttp_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	ddbEnvAK      = "E2E_DDB_AK"
	ddbEnvSK      = "E2E_DDB_SK"
	ddbConn       = "ddb"
	ddbFlagFile   = "ddbflags"
	ddbStartBound = 2 * time.Minute

	ddbKeysSeg = "keyslook"
	ddbSetSeg  = "setlook"
	ddbSnapSeg = "snapset"

	ddbMemberA = "alice"
	ddbMemberB = "bob"

	ddbSegmentsYAML = segHeaderYAML +
		"  - name: keyslook\n    connection: ddb\n    mode: lookup\n    layout: keys\n    lru: {hold: false}\n" +
		"  - name: setlook\n    connection: ddb\n    mode: lookup\n    layout: set\n    lru: {hold: false}\n" +
		"  - name: snapset\n    connection: ddb\n    mode: snapshot\n"
)

// ddbTable is the one table of the relay: the flag file and the segments live in it.
type ddbTable struct {
	client      *dynamodb.Client
	endpoint    string
	daxEndpoint string
	name        string
}

func newDDBTable(t *testing.T) *ddbTable {
	t.Helper()

	return newDDBTableOn(t, gopherstack.StartIsolated)
}

// newDDBTableOn makes the table on an emulator that start brings up: one with a DAX data plane or without.
func newDDBTableOn(t *testing.T, start func(context.Context) (*gopherstack.Server, error)) *ddbTable {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), ddbStartBound)
	defer cancel()

	srv, err := start(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, srv.Terminate()) })

	client := dynamodb.NewFromConfig(srv.MustAwsConfig(t))
	name := "semaphore_e2e"

	str := func(attr string) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: types.ScalarAttributeTypeS}
	}
	keys := func(hash, rng string) []types.KeySchemaElement {
		return []types.KeySchemaElement{
			{AttributeName: aws.String(hash), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(rng), KeyType: types.KeyTypeRange},
		}
	}

	_, err = client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			str(dynamoproto.AttrPK), str(dynamoproto.AttrSK), str(dynamoproto.AttrSeg), str(dynamoproto.AttrMID),
			str(dynamoschema.AttrGPK), str(dynamoschema.AttrGSK),
			{AttributeName: aws.String("upd"), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: keys(dynamoproto.AttrPK, dynamoproto.AttrSK),
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("changed"), KeySchema: keys(dynamoproto.AttrPK, "upd"),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
			},
			{
				IndexName: aws.String(
					dynamoproto.IndexMembers,
				),
				KeySchema:  keys(dynamoproto.AttrSeg, dynamoproto.AttrMID),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
			},
			{
				IndexName:  aws.String(dynamoschema.LastIndex),
				KeySchema:  keys(dynamoschema.AttrGPK, dynamoschema.AttrGSK),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
	require.NoError(t, err)

	_, err = client.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
		TableName: aws.String(name),
		TimeToLiveSpecification: &types.TimeToLiveSpecification{
			AttributeName: aws.String(dynamoschema.AttrExp), Enabled: aws.Bool(true),
		},
	})
	require.NoError(t, err)

	return &ddbTable{client: client, endpoint: srv.Endpoint, daxEndpoint: srv.DAXEndpoint, name: name}
}

func ddbS(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func ddbKey(partition, sortKey string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{dynamoproto.AttrPK: ddbS(partition), dynamoproto.AttrSK: ddbS(sortKey)}
}

// putFlag writes the item of a flag of the flag file ddbflags: it is on if the targeting key is in the segment.
func (d *ddbTable) putFlag(t *testing.T, flag, segmentName string) {
	t.Helper()

	boolean := func(value bool) types.AttributeValue { return &types.AttributeValueMemberBOOL{Value: value} }
	def := map[string]types.AttributeValue{
		"variations": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"on": boolean(true), "off": boolean(false),
		}},
		"targeting": &types.AttributeValueMemberL{Value: []types.AttributeValue{
			&types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"name": ddbS(
					"m",
				),
				"query":     ddbS(`targetingKey in segment("` + segmentName + `")`),
				"variation": ddbS("on"),
			}},
		}},
		"defaultRule": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"name": ddbS("default"), "variation": ddbS("off"),
		}},
	}

	item := ddbKey("v1#"+ddbFlagFile, "flag#"+flag)
	item["flag"] = ddbS(flag)
	item["def"] = &types.AttributeValueMemberM{Value: def}
	item["upd"] = &types.AttributeValueMemberN{Value: "1796000000000"}

	d.put(t, item)
}

// putTombstone writes the tombstone of a deleted flag as a writer does: del, a new upd and the time to live under both
// attributes, the usual one and the one that a table shared with the usage counters uses.
func (d *ddbTable) putTombstone(t *testing.T, flag string) {
	t.Helper()

	expiry := &types.AttributeValueMemberN{Value: "4102444800"}
	item := ddbKey("v1#"+ddbFlagFile, "flag#"+flag)
	item[dynamokey.AttrFlag] = ddbS(flag)
	item[dynamokey.AttrDel] = &types.AttributeValueMemberBOOL{Value: true}
	item[dynamokey.AttrUpd] = &types.AttributeValueMemberN{Value: "1796000000001"}
	item[dynamokey.AttrTTL] = expiry
	item[dynamoschema.AttrExp] = expiry

	d.put(t, item)
}

func (d *ddbTable) put(t *testing.T, item map[string]types.AttributeValue) {
	t.Helper()

	_, err := d.client.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String(d.name), Item: item})
	require.NoError(t, err)
}

// addMember writes a member item of a segment of the keys layout.
func (d *ddbTable) addMember(t *testing.T, segmentName, id string) {
	t.Helper()

	partition, err := dynamoproto.MemberPK(segmentName, id)
	require.NoError(t, err)

	d.put(t, ddbKey(partition, dynamoproto.SKMember))
}

// updateSet changes the String Set of a segment of the set layout: "ADD" or "DELETE".
func (d *ddbTable) updateSet(t *testing.T, action, segmentName string, ids ...string) {
	t.Helper()

	_, err := d.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:                 aws.String(d.name),
		Key:                       ddbKey(dynamoproto.MetaPK(segmentName), dynamoproto.SKSet),
		UpdateExpression:          aws.String(action + " ids :ids"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":ids": &types.AttributeValueMemberSS{Value: ids}},
	})
	require.NoError(t, err)
}

// raise announces a change as the writer does: version + 1 and the time of the change.
func (d *ddbTable) raise(t *testing.T, segmentName string, now int) {
	t.Helper()

	_, err := d.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:        aws.String(d.name),
		Key:              ddbKey(dynamoproto.MetaPK(segmentName), dynamoproto.SKMeta),
		UpdateExpression: aws.String("SET updatedAt = :now ADD version :one"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":now": &types.AttributeValueMemberN{Value: strconv.Itoa(now)},
			":one": &types.AttributeValueMemberN{Value: "1"},
		},
	})
	require.NoError(t, err)
}

// One DynamoDB table holds the flag file (read by the flag source of the connection) and the segments (read by the
// segment store of the same connection): a flag whose rules name a lookup segment of each layout and a snapshot
// segment is evaluated through the HTTP API, and a change that the writer announces with a raised metadata version is
// served within one metadata interval, for the snapshot and the lookup segments alike.
func TestE2E_DynamoDBOneTableFlagsAndSegments(t *testing.T) {
	t.Parallel()

	tbl := newDDBTable(t)

	for flag, seg := range map[string]string{"f-keys": ddbKeysSeg, ddbFlagSet: ddbSetSeg, "f-snap": ddbSnapSeg} {
		tbl.putFlag(t, flag, seg)
	}

	tbl.addMember(t, ddbKeysSeg, ddbMemberA)
	tbl.updateSet(t, "ADD", ddbSetSeg, ddbMemberA)
	tbl.updateSet(t, "ADD", ddbSnapSeg, ddbMemberA)

	for i, seg := range []string{ddbKeysSeg, ddbSetSeg, ddbSnapSeg} {
		tbl.raise(t, seg, 1_796_000_000_000+i)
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
		},
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
		extra: resolverSection, cold: true,
	})
	rig.flagLines = []string{"{connection: " + ddbConn + ", key: " + ddbFlagFile + ".json}"}
	rig.sets = valkeyRigSets()
	rig.sets[0].Sources = nil
	rig.segments = map[string][]byte{segObjectName: []byte(ddbSegmentsYAML)}

	rig.publish(t)
	rig.poll(t)

	await := func(flag, key string, want bool, msg string) {
		t.Helper()

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			got, evalErr := tryEval(rig, flag, key)
			if !assert.NoError(collect, evalErr, msg) {
				return
			}

			assert.False(collect, isStoreError(got), "%s: a failed lookup is no answer: %+v", msg, got)
			assert.Equal(collect, want, isMember(got), "%s: %+v", msg, got)
		}, sdkMetaWait, poll, msg)
	}

	for _, flag := range []string{"f-keys", ddbFlagSet, "f-snap"} {
		await(flag, ddbMemberA, true, flag+": a member")
		await(flag, ddbMemberB, false, flag+": a non-member (cached for the lookups)")
	}

	// the writer changes the snapshot segment and the set lookup segment, and announces both
	tbl.updateSet(t, "ADD", ddbSnapSeg, ddbMemberB)
	tbl.raise(t, ddbSnapSeg, 1_796_000_001_000)
	tbl.updateSet(t, "ADD", ddbSetSeg, ddbMemberB)
	tbl.updateSet(t, "DELETE", ddbSetSeg, ddbMemberA)
	tbl.raise(t, ddbSetSeg, 1_796_000_001_001)

	await("f-snap", ddbMemberB, true, "the snapshot segment is pulled again after the raised version")
	await(ddbFlagSet, ddbMemberB, true, "the lookup cache of the set segment is dropped: the new member")
	await(ddbFlagSet, ddbMemberA, false, "the lookup cache of the set segment is dropped: the removed member")

	// the keys lookup segment changed in place and announced: its cached negative answer is dropped
	tbl.addMember(t, ddbKeysSeg, ddbMemberB)
	tbl.raise(t, ddbKeysSeg, 1_796_000_001_002)

	await("f-keys", ddbMemberB, true, "the lookup cache of the keys segment is dropped")

	status := rig.core.Status().Segments.Sets[setName]
	require.Contains(t, status.Snapshots, ddbSnapSeg)
	assert.Equal(t, segmentruntime.VersionFromSDK, status.Snapshots[ddbSnapSeg].VersionSource)
	assert.Equal(t, int64(2), status.Snapshots[ddbSnapSeg].SDK.Version)

	for _, name := range []string{ddbKeysSeg, ddbSetSeg} {
		require.Contains(t, status.Lookups, name)
		assert.Equal(t, segmentruntime.VersionFromSDK, status.Lookups[name].VersionSource, name)
	}

	// the ops port shows the snapshot segment with the metadata that the relay read
	code, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, json.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	var shown []model.SegmentVersionInfo

	for i := range info.Config.FlagSets {
		if info.Config.FlagSets[i].Name == setName {
			shown = info.Config.FlagSets[i].Segments.DynamicStates.Snapshots
		}
	}

	require.Len(t, shown, 1)
	assert.Equal(t, ddbSnapSeg, shown[0].Name)
	assert.Equal(t, "sdk", shown[0].VersionSource)
	assert.Equal(t, int64(2), shown[0].SDK.Version)
	assert.Equal(t, time.UTC, shown[0].SDK.UpdatedAt.Location())
}
