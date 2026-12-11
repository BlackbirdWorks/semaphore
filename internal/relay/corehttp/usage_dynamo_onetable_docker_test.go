//go:build docker

package corehttp_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// One DynamoDB table holds the flags (v1#), the segments (s1#, with the writer index) and the usage (u1#, u3#, u4#,
// with last-index), with the time to live on exp: a relay serves a flag whose rule uses a lookup segment, counts the
// use of the flag, the roll-up folds the closed hour, and the usage reader takes the counts from the aggregate.
func TestE2E_DynamoDBOneTableFlagsSegmentsAndUsage(t *testing.T) {
	t.Parallel()

	tbl := newDDBTable(t)
	tbl.putFlag(t, ddbFlagSet, ddbSetSeg)
	tbl.putTombstone(t, "gone")
	tbl.updateSet(t, "ADD", ddbSetSeg, ddbMemberA)
	tbl.raise(t, ddbSetSeg, 1_796_000_000_000)

	env := map[string]string{ddbEnvAK: gopherstack.AccessKey, ddbEnvSK: gopherstack.SecretKey}
	clk := &usageClock{}
	clk.at(0)

	ticks := make(chan time.Time)

	rig := buildV2(t, &v2Options{
		connections: "  " + ddbConn + ":\n    type: dynamodb\n    region: " + gopherstack.Region + "\n    endpoint: " +
			tbl.endpoint + "\n    table: " + tbl.name + "\n    consistentRead: true\n" +
			"    timeouts: {request: 5s}\n    retry: {maxAttempts: 3}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: E2E_DDB_AK}, secretAccessKey: {fromEnv: E2E_DDB_SK}}\n",
		secrets: bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		}},
		extra: resolverSection, cold: true,
		usage: &usageOptions{
			now: clk.Now, ticks: ticks,
			more: "  dynamousage: {kind: dynamodb, connection: " + ddbConn + ", eventType: usage, tableName: " +
				tbl.name + ", rollUp: false, flushInterval: 100ms}\n",
		},
	}, func(_ string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
		return exporter.NewManager[events.Event]([]exporter.Config{cfg}, 0, logger)
	})
	rig.flagLines = []string{"{connection: " + ddbConn + ", key: " + ddbFlagFile + ".json}"}
	rig.sets = valkeyRigSets()
	rig.sets[0].Sources = nil
	rig.segments = map[string][]byte{segObjectName: []byte(ddbSegmentsYAML)}

	rig.publish(t)
	rig.poll(t)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, ddbFlagSet, ddbMemberA)
		if assert.NoError(collect, err) {
			assert.True(collect, isMember(got), "%+v", got)
		}
	}, sdkMetaWait, poll)

	// end the window: the records go to the exporter, which writes them at its next flush
	clk.at(time.Minute)

	before := rig.core.Usage().Stats().Drains

	select {
	case ticks <- usageEpoch().Add(time.Minute):
	case <-time.After(waitBound):
		require.FailNow(t, "the window did not end")
	}

	require.Eventually(t, func() bool { return rig.core.Usage().Stats().Drains > before }, waitBound, time.Millisecond)

	hour := usageEpoch().Truncate(time.Hour)
	late := hour.Add(time.Hour).Add(2 * time.Hour) // after the first pass of the hour

	atLate := dynamodbstore.WithNow(func() time.Time { return late })

	roller, err := dynamodbstore.NewRoller(tbl.client, tbl.name, atLate)
	require.NoError(t, err)

	reader, err := dynamodbstore.New(tbl.client, tbl.name, atLate)
	require.NoError(t, err)

	var counts int64

	// the exporter flushes on its own interval: fold when the packed counts are in the table
	require.Eventually(t, func() bool {
		series, readErr := reader.Counts(t.Context(), setName, store.Hour, hour, hour.Add(time.Hour), nil)
		if readErr != nil || len(series) != 1 {
			return false
		}

		counts = series[0].Buckets[0].Count

		return counts > 0
	}, waitBound, 50*time.Millisecond)

	report, err := roller.RollUp(t.Context(), &dynamodbstore.RollUpOptions{
		From: hour, Until: hour.Add(time.Hour), FlagSets: []string{setName}, Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, report.BucketsFolded)

	series, err := reader.Counts(t.Context(), setName, store.Hour, hour, hour.Add(time.Hour), []string{ddbFlagSet})
	require.NoError(t, err)
	require.Len(t, series, 1)
	assert.Equal(t, counts, series[0].Buckets[0].Count, "the aggregate holds what the packed items held")

	got, err := tbl.client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(tbl.name), ConsistentRead: aws.Bool(true),
		Key: ddbKey(dynamoschema.AggHourPK(setName, hour), dynamoschema.MarkerSK),
	})
	require.NoError(t, err)
	assert.NotEmpty(t, got.Item, "the marker of the closed hour is in the same table")

	// a tombstone carries the one time under both attributes, so that the one TTL attribute of the table can be exp
	gone, err := tbl.client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(tbl.name), ConsistentRead: aws.Bool(true),
		Key: ddbKey("v1#"+ddbFlagFile, "flag#gone"),
	})
	require.NoError(t, err)
	assert.Contains(t, gone.Item, dynamokey.AttrExp, "the tombstone carries exp, the TTL attribute of the shared table")
	assert.Equal(t, gone.Item[dynamokey.AttrTTL], gone.Item[dynamokey.AttrExp], "the same time under ttl")
}
