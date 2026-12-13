//go:build docker

package dynamodbexporter_test

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// bound is the longest a docker test waits for the emulator.
const bound = 90 * time.Second

// emulatorAttempts is the number of attempts of a request to the emulator, the first one included. The default of the
// SDK is 3. With the default, one run in 33 of TestStore_ContractEmulator failed on gopherstack 1.10.3: first one read
// with "use of closed network connection" or "connection reset by peer", then every CreateTable of the next subtests
// with "exceeded maximum number of attempts, 4". The first is the smithy-go bug aws/smithy-go#719 (fix: pull request
// aws/smithy-go#767, not released), which closes the connection of a request whose answer is still being read; the
// second was reproduced against a bare SDK client only when the host held tens of thousands of sockets in TIME_WAIT
// (many clients with their own connections), never against a quiet host, and the emulator logged no error at either.
// Remove the raise when the smithy-go fix is released and in go.mod. The retry quota of the SDK client (500
// tokens, 14 for each retry of a dropped connection) is off for the same reason: with 32 parallel reads on one client
// the drops use it up, and the read then fails with "retry quota exceeded" long before the attempts are used.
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
	cfg.Retryer = func() aws.Retryer {
		return retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = emulatorAttempts
			o.RateLimiter = ratelimit.None
		})
	}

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

func (tb table) exporter(t *testing.T) *dynamodbexporter.Exporter {
	t.Helper()

	exp := newExporter(t, tb.client)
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

// hourBase and dayBase are the keys of a bucket without the shard: the partition of a flag is the base and its shard.
func hourBase(set string, start time.Time) string { return dynamoschema.HourPK(set, start, "") }

func dayBase(set string, start time.Time) string { return dynamoschema.DayPK(set, start, "") }

// total is the sum of the totals of every writer of a flag in a bucket (the base is [hourBase] or [dayBase]), read
// consistently from the partition of its shard; found is the number of writer items that hold the flag.
func (tb table) total(t *testing.T, base, flag string) (int64, int) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	partition := base + dynamoschema.Shard(flag)

	var (
		sum, found int64
		start      map[string]types.AttributeValue
	)

	for {
		out, err := tb.client.Query(ctx, &dynamodb.QueryInput{
			TableName: aws.String(tb.name), ConsistentRead: aws.Bool(true),
			KeyConditionExpression:    aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":p": strAttr(partition)},
			ExclusiveStartKey:         start,
		})
		require.NoError(t, err)

		for _, item := range out.Items {
			totals, ok := item["c"].(*types.AttributeValueMemberM)
			if !ok {
				continue
			}

			if held, has := totals.Value[flag].(*types.AttributeValueMemberN); has {
				count, parseErr := strconv.ParseInt(held.Value, 10, 64)
				require.NoError(t, parseErr)

				sum += count
				found++
			}
		}

		if out.LastEvaluatedKey == nil {
			return sum, int(found)
		}

		start = out.LastEvaluatedKey
	}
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
	exp := tbl.exporter(t)
	used := now().Add(-time.Minute)

	send(t, exp, usageEvent("web", "f", 3, used))
	send(t, exp, usageEvent("web", "f", 4, used))

	hourly := hourBase("web", used.Truncate(time.Hour))
	sum, writers := tbl.total(t, hourly, "f")
	assert.EqualValues(t, 7, sum, "the writer holds its running total")
	assert.Equal(t, 1, writers, "one item for one writer")

	daily := dayBase("web", used.Truncate(24*time.Hour))
	sum, writers = tbl.total(t, daily, "f")
	assert.EqualValues(t, 7, sum)
	assert.Equal(t, 1, writers)
}

// N exporters write the same keys at once: no count is lost. Each is a writer of its own items.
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
			exp := tbl.exporter(t)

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

	hour := hourBase("web", used.Truncate(time.Hour))
	day := dayBase("web", used.Truncate(24*time.Hour))

	sum, found := tbl.total(t, hour, "shared")
	assert.EqualValues(t, writers*flushes, sum)
	assert.Equal(t, writers, found, "one item for each writer")

	sum, _ = tbl.total(t, hour, "other")
	assert.EqualValues(t, 2*writers*flushes, sum)

	sum, _ = tbl.total(t, day, "shared")
	assert.EqualValues(t, writers*flushes, sum)
}

func TestDocker_LastUseNeverMovesBack(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	exp := tbl.exporter(t)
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

	// an older use, from another relay (the first use that a process sees is written at once): the condition fails,
	// which is no error, and nothing changes (the index key neither)
	send(t, tbl.exporter(t), usageEvent("web", "f", 1, t100.Add(-50*time.Second)))
	check(t100, now().Add(3*time.Hour))

	// a newer one moves everything, the expiry too
	later := tbl.exporter(t)
	later.Now = func() time.Time { return now().Add(time.Hour) }
	send(t, later, usageEvent("web", "f", 1, t100.Add(50*time.Second)))
	check(t100.Add(50*time.Second), now().Add(4*time.Hour))

	// a retention of zero removes the expiry
	forever := tbl.exporter(t)
	forever.LastUsedRetention = 0
	send(t, forever, usageEvent("web", "f", 1, t100.Add(60*time.Second)))

	item := tbl.get(t, partition, "f")
	assert.Equal(t, t100.Add(60*time.Second).Unix(), intOf(t, item, "at"))
	assert.NotContains(t, item, "exp", "the item never expires")
}

// The index lists the last uses of one flag set in the order of (time, flag), and no counter.
func TestDocker_LastIndexOrder(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	exp := tbl.exporter(t)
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
	exp := tbl.exporter(t)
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
			sum, found := tbl.total(t, hourBase(set, used.Truncate(time.Hour)), flag)
			assert.EqualValues(t, 4, sum, "set %q flag %q", set, flag)
			assert.Equal(t, 1, found, "set %q flag %q", set, flag)
		}
	}
}

func TestDocker_MissingTable(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, false)

	exp := tbl.exporter(t)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}))
	assert.Positive(t, exp.Stats().Dirty, "the counts are kept for the next flush")
}

// poisoner puts a counter whose version is not a number under the key of the first write of a flag, as a damaged table
// would.
type poisoner struct {
	*dynamodb.Client

	flag string
}

func (p poisoner) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	totals, _ := req.ExpressionAttributeValues[":c"].(*types.AttributeValueMemberM)
	if totals != nil && strings.HasPrefix(strValue(req.Key["pk"]), "u3#h#") && hasFlag(totals, p.flag) {
		_, err := p.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: req.TableName,
			Item: map[string]types.AttributeValue{
				"pk": req.Key["pk"],
				"sk": req.Key["sk"],
				"n":  strAttr("not a number"),
			},
		})
		if err != nil {
			return nil, wrapped(err)
		}
	}

	out, err := p.Client.UpdateItem(ctx, req, opts...)

	return out, wrapped(err)
}

func hasFlag(totals *types.AttributeValueMemberM, flag string) bool {
	_, has := totals.Value[flag]

	return has
}

func strValue(value types.AttributeValue) string {
	got, _ := value.(*types.AttributeValueMemberS)
	if got == nil {
		return ""
	}

	return got.Value
}

// A counter item that cannot take a number (its version is a string) does not fail the flush or hold the others back:
// the condition refuses it (a string is not a number) and the rest is written (the flags are in other shards).
func TestDocker_DamagedItemDoesNotBlockTheRest(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	used := now().Add(-time.Minute)
	hour := hourBase("web", used.Truncate(time.Hour))
	exp := tbl.exporter(t)
	exp.Client = poisoner{Client: tbl.client, flag: "bad"}

	require.NotEqual(t, dynamoschema.Shard("bad"), dynamoschema.Shard("good"), "the flags do not share an item")

	send(t, exp, usageEvent("web", "bad", 1, used), usageEvent("web", "good", 5, used))

	sum, _ := tbl.total(t, hour, "good")
	assert.EqualValues(t, 5, sum, "the rest is written")

	day, _ := tbl.total(t, dayBase("web", used.Truncate(24*time.Hour)), "bad")
	assert.EqualValues(t, 1, day, "the daily counter of the same flag is no part of the damage")
}

// lostAnswer applies every write and then answers with an error while it is on.
type lostAnswer struct {
	*dynamodb.Client

	on atomic.Bool
}

func (l *lostAnswer) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	out, err := l.Client.UpdateItem(ctx, req, opts...)
	if err == nil && l.on.Load() && strings.HasPrefix(strValue(req.Key["pk"]), "u3#") {
		return nil, errRefused
	}

	return out, wrapped(err)
}

// Every answer of a flush is lost although the writes were applied: Export returns nil (the batch is counted), the
// next flush writes the same absolute totals with the new record, and the sum is exact, one item.
func TestDocker_LostAnswerCountsOnce(t *testing.T) {
	t.Parallel()

	tbl := newTable(t, true)
	lossy := &lostAnswer{Client: tbl.client}
	exp := tbl.exporter(t)
	exp.Client = lossy
	used := now().Add(-time.Minute)

	lossy.on.Store(true)
	send(t, exp, usageEvent("web", "f", 5, used))
	assert.Equal(t, 2, exp.Stats().Dirty)
	lossy.on.Store(false)

	send(t, exp, usageEvent("web", "f", 9, used.Add(time.Second)))

	sum, found := tbl.total(t, hourBase("web", used.Truncate(time.Hour)), "f")
	assert.EqualValues(t, 14, sum)
	assert.Equal(t, 1, found)
	assert.Zero(t, exp.Stats().Dirty)
}
