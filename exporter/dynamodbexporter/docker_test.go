//go:build docker

package dynamodbexporter_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// bound is the longest a docker test waits for the emulator.
const bound = 90 * time.Second

// emulatorAttempts is the number of attempts of a request to the emulator, the first one included. The default of the
// SDK is 3. TODO: remove the raise when BlackbirdWorks/gopherstack issue 2568 (the emulator drops connections now and
// then, reproduced with a bare SDK client) is fixed.
const emulatorAttempts = 10

// table is a table of the shared emulator, made as the user guide says, and a client of it.
type table struct {
	client *dynamodb.Client
	name   string
}

func newTable(t *testing.T, create bool) table {
	t.Helper()

	srv := gopherstack.Connect(t)
	cfg := srv.MustAwsConfig(t)
	cfg.RetryMaxAttempts = emulatorAttempts

	tbl := table{client: dynamodb.NewFromConfig(cfg), name: gopherstack.UniqueName(t, "usage")}

	if !create {
		return tbl
	}

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	_, err := tbl.client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(tbl.name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("gpk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("gsk"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String(dynamoschema.LastIndex),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("gpk"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("gsk"), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}},
	})
	require.NoError(t, err)

	_, err = tbl.client.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{
		TableName: aws.String(tbl.name),
		TimeToLiveSpecification: &types.TimeToLiveSpecification{
			AttributeName: aws.String("exp"),
			Enabled:       aws.Bool(true),
		},
	})
	require.NoError(t, err)

	return tbl
}

func (tb table) exporter() *dynamodbexporter.Exporter {
	exp := newExporter(tb.client)
	exp.Table = tb.name
	exp.Timeout = bound

	return exp
}

// get is the item with that key, read consistently; nil when there is none.
func (tb table) get(t *testing.T, partition, sort string) map[string]types.AttributeValue {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	out, err := tb.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(tb.name), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{"pk": strAttr(partition), "sk": strAttr(sort)},
	})
	require.NoError(t, err)

	return out.Item
}

func strAttr(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

// textOf is the string of an attribute.
func textOf(t *testing.T, item map[string]types.AttributeValue, name string) string {
	t.Helper()

	got, ok := item[name].(*types.AttributeValueMemberS)
	require.True(t, ok, "attribute %s is a string", name)

	return got.Value
}

func intOf(t *testing.T, item map[string]types.AttributeValue, name string) int64 {
	t.Helper()

	got, ok := item[name].(*types.AttributeValueMemberN)
	require.True(t, ok, "attribute %s is a number", name)

	value, err := strconv.ParseInt(got.Value, 10, 64)
	require.NoError(t, err)

	return value
}

func send(t *testing.T, exp *dynamodbexporter.Exporter, events ...exporter.ExportableEvent) {
	t.Helper()

	require.NoError(t, exp.Export(t.Context(), events))
}

func TestDocker_CountsAddAcrossFlushes(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	exp := tbl.exporter()
	used := now().Add(-time.Minute)

	send(t, exp, usageEvent("web", "f", 3, used))
	send(t, exp, usageEvent("web", "f", 4, used))

	hour := tbl.get(t, dynamoschema.HourPK("web", used.Truncate(time.Hour)), "f")
	require.NotNil(t, hour)
	assert.EqualValues(t, 7, intOf(t, hour, "n"))
	assert.Equal(t, used.Truncate(time.Hour).Add(time.Hour+time.Hour).Unix(), intOf(t, hour, "exp"))

	day := tbl.get(t, dynamoschema.DayPK("web", used.Truncate(24*time.Hour)), "f")
	require.NotNil(t, day)
	assert.EqualValues(t, 7, intOf(t, day, "n"))
}

// N exporters write the same keys at once: no count is lost. The counts are added on the server.
func TestDocker_ConcurrentExportersLoseNothing(t *testing.T) {
	t.Parallel()

	const writers, flushes = 8, 3

	tbl := newTable(t, true)
	used := now().Add(-time.Minute)

	var (
		group sync.WaitGroup
		errs  [writers]error
	)

	for i := range writers {
		group.Go(func() {
			exp := tbl.exporter()

			for range flushes {
				errs[i] = exp.Export(context.Background(), []exporter.ExportableEvent{
					usageEvent("web", "shared", 1, used), usageEvent("web", "other", 2, used),
				})
				if errs[i] != nil {
					return
				}
			}
		})
	}

	group.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	hour := used.Truncate(time.Hour)
	assert.EqualValues(t, writers*flushes, intOf(t, tbl.get(t, dynamoschema.HourPK("web", hour), "shared"), "n"))
	assert.EqualValues(t, 2*writers*flushes, intOf(t, tbl.get(t, dynamoschema.HourPK("web", hour), "other"), "n"))
	assert.EqualValues(
		t,
		writers*flushes,
		intOf(t, tbl.get(t, dynamoschema.DayPK("web", used.Truncate(24*time.Hour)), "shared"), "n"),
	)
}

func TestDocker_LastUseNeverMovesBack(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	exp := tbl.exporter()
	partition := dynamoschema.LastPK("web")
	t100 := time.Unix(4_000_000_100, 0).UTC()

	check := func(want time.Time, wantExp time.Time) {
		item := tbl.get(t, partition, "f")
		require.NotNil(t, item)
		assert.Equal(t, want.Unix(), intOf(t, item, "at"))
		assert.Equal(t, wantExp.Unix(), intOf(t, item, "exp"))
		assert.Equal(t, partition, textOf(t, item, "gpk"))

		gsk, _ := dynamoschema.LastGSK(want.Unix(), "f")
		assert.Equal(t, gsk, textOf(t, item, "gsk"), "the index key moves with at")
	}

	send(t, exp, usageEvent("web", "f", 1, t100))
	check(t100, now().Add(3*time.Hour))

	// an older use: the condition fails, which is no error, and nothing changes (the index key neither)
	send(t, exp, usageEvent("web", "f", 1, t100.Add(-50*time.Second)))
	check(t100, now().Add(3*time.Hour))

	// a newer one moves everything, the expiry too
	exp.Now = func() time.Time { return now().Add(time.Hour) }
	send(t, exp, usageEvent("web", "f", 1, t100.Add(50*time.Second)))
	check(t100.Add(50*time.Second), now().Add(4*time.Hour))

	// a retention of zero removes the expiry
	exp.LastUsedRetention = 0
	send(t, exp, usageEvent("web", "f", 1, t100.Add(60*time.Second)))

	item := tbl.get(t, partition, "f")
	assert.Equal(t, t100.Add(60*time.Second).Unix(), intOf(t, item, "at"))
	assert.NotContains(t, item, "exp", "the item never expires")
}

// The index lists the last uses of one flag set in the order of (time, flag), and no counter.
func TestDocker_LastIndexOrder(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	exp := tbl.exporter()
	base := time.Unix(4_000_000_000, 0).UTC()

	send(t, exp,
		usageEvent("a#b", "late", 1, base.Add(30*time.Second)),
		usageEvent("a#b", "early", 1, base),
		usageEvent("a#b", "tie", 1, base.Add(10*time.Second)),
		usageEvent("a#b", "also", 1, base.Add(10*time.Second)),
		usageEvent("a", "other-set", 1, base),
	)

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	out, err := tbl.client.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(tbl.name), IndexName: aws.String(dynamoschema.LastIndex),
		KeyConditionExpression:    aws.String("gpk = :p"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":p": strAttr(dynamoschema.LastPK("a#b"))},
	})
	require.NoError(t, err)

	got := make([]string, 0, len(out.Items))
	for _, item := range out.Items {
		got = append(got, textOf(t, item, "sk"))
	}

	assert.Equal(t, []string{"early", "also", "tie", "late"}, got)
}

func TestDocker_UnusualNames(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	exp := tbl.exporter()
	used := now().Add(-time.Minute)
	sets := []string{"a#b", "100%", "%23", "\u65e5\u672c\u8a9e#\u2713", "", "has space/slash"}
	flags := []string{"$f.x", "#hash", "\u00e9-\u65e5\u672c", "with\x00nul"}

	events := make([]exporter.ExportableEvent, 0, len(sets)*len(flags))

	for _, set := range sets {
		for _, flag := range flags {
			events = append(events, usageEvent(set, flag, 2, used))
		}
	}

	send(t, exp, events...)
	send(t, exp, events...)

	for _, set := range sets {
		for _, flag := range flags {
			item := tbl.get(t, dynamoschema.HourPK(set, used.Truncate(time.Hour)), flag)
			require.NotNil(t, item, "set %q flag %q", set, flag)
			assert.EqualValues(t, 4, intOf(t, item, "n"), "set %q flag %q", set, flag)

			got, ok := dynamoschema.SetOf(dynamoschema.LastPK(set))
			require.True(t, ok)
			assert.Equal(t, set, got)
		}
	}
}

func TestDocker_MissingTable(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, false)

	err := tbl.exporter().Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())})
	require.ErrorIs(t, err, dynamodbexporter.ErrMissingTable)
	assert.NotContains(t, err.Error(), tbl.name)
}

// An item that DynamoDB refuses for good is dropped and the rest is written: here a counter whose n is not a number,
// so that the ADD is a ValidationException.
func TestDocker_RefusedItemIsDropped(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	used := now().Add(-time.Minute)
	badKey := dynamoschema.HourPK("web", used.Truncate(time.Hour))

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	_, err := tbl.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tbl.name),
		Item: map[string]types.AttributeValue{
			"pk": strAttr(badKey),
			"sk": strAttr("bad"),
			"n":  strAttr("not a number"),
		},
	})
	require.NoError(t, err)

	send(t, tbl.exporter(), usageEvent("web", "bad", 1, used), usageEvent("web", "good", 5, used))

	assert.EqualValues(t, 5, intOf(t, tbl.get(t, badKey, "good"), "n"), "the rest is written")
	assert.Equal(t, "not a number", textOf(t, tbl.get(t, badKey, "bad"), "n"))
	assert.EqualValues(t, 1, intOf(t, tbl.get(t, dynamoschema.DayPK("web", used.Truncate(24*time.Hour)), "bad"), "n"),
		"the daily counter of the same flag is no part of the refusal")
}
