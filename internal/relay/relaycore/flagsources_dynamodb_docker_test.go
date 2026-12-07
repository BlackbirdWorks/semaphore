//go:build docker

package relaycore_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const dockerFlagG = "g"

// emulatorFlags writes the items of the single table of the emulator the way a writer does.
type emulatorFlags struct {
	client *dynamodb.Client
	table  string
	file   string
}

func (e *emulatorFlags) put(t *testing.T, flag string, value int, upd int64, tombstone bool) {
	t.Helper()

	item := map[string]types.AttributeValue{
		"pk":   &types.AttributeValueMemberS{Value: "v1#" + e.file},
		"sk":   &types.AttributeValueMemberS{Value: "flag#" + flag},
		"flag": &types.AttributeValueMemberS{Value: flag},
		"upd":  &types.AttributeValueMemberN{Value: strconv.FormatInt(upd, 10)},
	}

	if tombstone {
		item["del"] = &types.AttributeValueMemberBOOL{Value: true}
	} else {
		item["def"] = &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"variations": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"v": &types.AttributeValueMemberN{Value: strconv.Itoa(value)},
			}},
			"defaultRule": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"variation": &types.AttributeValueMemberS{Value: "v"},
			}},
		}}
	}

	_, err := e.client.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String(e.table), Item: item})
	require.NoError(t, err)
}

func (e *emulatorFlags) create(t *testing.T) {
	t.Helper()

	_, err := e.client.CreateTable(t.Context(), &dynamodb.CreateTableInput{
		TableName:   aws.String(e.table),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("upd"), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String("changed"),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("upd"), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
		}},
	})
	require.NoError(t, err)
}

// served is the value of a flag in the flag set of the empty key, and whether the flag exists.
func (r *rig) served(flag string) (any, bool) {
	set, _ := r.core.Holder().Load().Route("")
	if set == nil {
		return nil, false
	}

	res, err := r.core.Evaluator().RawVariation(context.Background(), set, flag, ffcontext.NewEvaluationContext("user"), nil)

	return res.Value, err == nil
}

// The relay on the single table of the gopherstack emulator, built through the bootstrap file: two flags are served; a
// changed item and a tombstone are served after the next pass, and the passes after the first read only what changed.
// A hard delete is seen at the reconcile read (10 minutes): the build path has no timing setting, so that row runs in
// the store tests (TestEmulator_DeltaContract).
func TestE2E_FlagSourcesDynamoDBEmulator(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	flags := &emulatorFlags{
		client: dynamodb.NewFromConfig(srv.MustAwsConfig(t)),
		table:  gopherstack.UniqueName(t, "flags"),
		file:   "flagtable",
	}
	flags.create(t)
	flags.put(t, flagName, 7, 1000, false)
	flags.put(t, dockerFlagG, 8, 1001, false)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{
		hookEnv: hookURL, "AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey,
	})
	// the retry raise: see BlackbirdWorks/gopherstack issue 2568
	doc := "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: " + gopherstack.Region + "\n    endpoint: " +
		srv.Endpoint + "\n    table: " + flags.table + "\n    retry: {maxAttempts: 10}\n" +
		"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
		"flags:\n  sources:\n    - {connection: ddb, key: " + flags.file + ".json}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	harness := startFlags(t, doc, opts, &flagStore{})
	harness.awaitGeneration(t, 1)

	got, route := harness.value("")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 7, got)

	got, found := harness.served(dockerFlagG)
	assert.True(t, found)
	assert.EqualValues(t, 8, got)

	fileStats := func() (full, delta int) {
		incremental := harness.core.Status().Incremental
		require.Len(t, incremental, 1)
		require.Len(t, incremental[0].Files, 1)

		stats := incremental[0].Files[0].Stats

		return stats.FullPasses, stats.DeltaPasses
	}

	full, delta := fileStats()
	assert.Equal(t, 1, full)
	assert.Zero(t, delta)

	// a changed item with a newer update time: served after the next pass, which read only what changed
	flags.put(t, flagName, 70, 2000, false)
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("")
	assert.EqualValues(t, 70, got)

	full, delta = fileStats()
	assert.Equal(t, 1, full, "no second full read")
	assert.Equal(t, 1, delta)

	// a tombstone: the flag is gone after the next pass
	flags.put(t, dockerFlagG, 0, 3000, true)
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	_, found = harness.served(dockerFlagG)
	assert.False(t, found, "the flag of the tombstone is gone")

	got, _ = harness.value("")
	assert.EqualValues(t, 70, got, "the other flag is still served")

	full, delta = fileStats()
	assert.Equal(t, 1, full)
	assert.Equal(t, 2, delta)
}
