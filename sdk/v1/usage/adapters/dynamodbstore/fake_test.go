package dynamodbstore_test

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

const farFuture = "4085380800"

const (
	setName   = "default"
	flagA     = "a"
	flagB     = "b"
	tableName = "usage_table"
)

type item = map[string]types.AttributeValue

// fakeTable is an in-memory DynamoDB that answers the two calls of the adapter as the service does: a query on the
// table or on the index in key order, Limit as a count of evaluated items (the filter comes after it), a
// LastEvaluatedKey where the service sets one, and a BatchGetItem that refuses more than 100 keys or a repeated key.
type fakeTable struct {
	// before is called at the start of each call with its number (from 1) and kind: a non-nil error is the answer.
	before func(n int, kind string) error
	// leave is the number of the keys of a BatchGetItem that the call leaves unprocessed (from the end).
	leave func(n int, keys int) int
	items []item
	calls []string
	// page is the most items that a query of the table evaluates in one answer; zero is all of them.
	page   int
	mu     sync.Mutex
	nilOut bool
	// block makes every call wait for the end of its context.
	block bool
	// boom makes every call panic.
	boom bool
	// stuck makes a query of the index answer with a LastEvaluatedKey and no item, for ever.
	stuck bool
}

var _ dynamodbstore.Client = (*fakeTable)(nil)

func (f *fakeTable) enter(ctx context.Context, kind, text string) error {
	f.mu.Lock()
	f.calls = append(f.calls, text)
	n := len(f.calls)
	before, block, boom := f.before, f.block, f.boom
	f.mu.Unlock()

	if boom {
		panic("client crashed")
	}

	if block {
		<-ctx.Done()

		return fmt.Errorf("blocked: %w", ctx.Err())
	}

	if before != nil {
		return before(n, kind)
	}

	return nil
}

func str(item item, name string) string {
	got, _ := item[name].(*types.AttributeValueMemberS)
	if got == nil {
		return ""
	}

	return got.Value
}

func intValue(attr types.AttributeValue) (int64, bool) {
	got, ok := attr.(*types.AttributeValueMemberN)
	if !ok {
		return 0, false
	}

	value, err := strconv.ParseInt(got.Value, 10, 64)

	return value, err == nil
}

// indexKey orders the entries of the index.
func indexKey(it item) string {
	return str(it, "gsk") + "\x00" + str(it, "pk") + "\x00" + str(it, "sk")
}

func (f *fakeTable) Query(
	ctx context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	err := f.enter(ctx, "query", renderQuery(in))
	if err != nil {
		return nil, err
	}

	if f.nilOut {
		var none *dynamodb.QueryOutput

		return none, nil
	}

	if f.stuck {
		return &dynamodb.QueryOutput{LastEvaluatedKey: item{"pk": strAttr("x"), "sk": strAttr("y")}}, nil
	}

	partition := str(map[string]types.AttributeValue{"v": in.ExpressionAttributeValues[":p"]}, "v")
	indexed := in.IndexName != nil

	var rows []item

	for _, held := range f.items {
		switch {
		case indexed && str(held, "gpk") == partition && str(held, "gsk") < str(
			map[string]types.AttributeValue{"v": in.ExpressionAttributeValues[":end"]}, "v"):
			rows = append(rows, held)
		case !indexed && str(held, "pk") == partition:
			rows = append(rows, held)
		}
	}

	order := func(it item) string {
		if indexed {
			return indexKey(it)
		}

		return str(it, "sk")
	}

	sort.Slice(rows, func(i, j int) bool { return order(rows[i]) < order(rows[j]) })

	if start := in.ExclusiveStartKey; start != nil {
		rows = slices.DeleteFunc(rows, func(it item) bool { return order(it) <= order(start) })
	}

	limit := len(rows)
	if in.Limit != nil {
		limit = min(limit, int(*in.Limit))
	}

	if !indexed && f.page > 0 {
		limit = min(limit, f.page)
	}

	evaluated := rows[:limit]
	out := &dynamodb.QueryOutput{}

	if limit < len(rows) || (in.Limit != nil && limit == int(*in.Limit)) {
		last := evaluated[len(evaluated)-1]
		out.LastEvaluatedKey = item{"pk": last["pk"], "sk": last["sk"]}

		if indexed {
			out.LastEvaluatedKey["gpk"], out.LastEvaluatedKey["gsk"] = last["gpk"], last["gsk"]
		}
	}

	now, _ := intValue(in.ExpressionAttributeValues[":now"])

	for _, held := range evaluated {
		_, hasExp := held["exp"]
		exp, isNumber := intValue(held["exp"])

		if in.FilterExpression != nil && hasExp && !(isNumber && exp > now) {
			continue
		}

		out.Items = append(out.Items, held)
	}

	return out, nil
}

func (f *fakeTable) BatchGetItem(
	ctx context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	err := f.enter(ctx, "batch", renderBatch(in))
	if err != nil {
		return nil, err
	}

	if f.nilOut {
		var none *dynamodb.BatchGetItemOutput

		return none, nil
	}

	request := in.RequestItems[tableName]
	seen := map[string]bool{}

	if len(request.Keys) > 100 {
		return nil, &smithy.GenericAPIError{Code: "ValidationException", Message: "too many keys"}
	}

	for _, key := range request.Keys {
		id := str(key, "pk") + "\x00" + str(key, "sk")
		if seen[id] {
			return nil, &smithy.GenericAPIError{Code: "ValidationException", Message: "duplicate key"}
		}

		seen[id] = true
	}

	left := 0
	if f.leave != nil {
		f.mu.Lock()
		left = f.leave(len(f.calls), len(request.Keys))
		f.mu.Unlock()
	}

	keep := request.Keys[:len(request.Keys)-left]
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]item{}}

	for _, key := range keep {
		for _, held := range f.items {
			if str(held, "pk") == str(key, "pk") && str(held, "sk") == str(key, "sk") {
				out.Responses[tableName] = append(out.Responses[tableName], held)
			}
		}
	}

	if left > 0 {
		out.UnprocessedKeys = map[string]types.KeysAndAttributes{tableName: {Keys: request.Keys[len(keep):]}}
	}

	return out, nil
}

// text writes an attribute value.
func text(attr types.AttributeValue) string {
	switch value := attr.(type) {
	case *types.AttributeValueMemberS:
		return strconv.Quote(value.Value)
	case *types.AttributeValueMemberN:
		return value.Value
	}

	return "?"
}

func renderMap(values map[string]types.AttributeValue) string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	parts := make([]string, len(keys))
	for i, key := range keys {
		parts[i] = key + "=" + text(values[key])
	}

	return "{" + strings.Join(parts, " ") + "}"
}

func renderQuery(in *dynamodb.QueryInput) string {
	var out strings.Builder

	fmt.Fprintf(&out, "query\n")

	if in.IndexName != nil {
		fmt.Fprintf(&out, "index: %s\n", *in.IndexName)
	}

	fmt.Fprintf(&out, "key: %s\n", *in.KeyConditionExpression)

	if in.FilterExpression != nil {
		fmt.Fprintf(&out, "filter: %s\n", *in.FilterExpression)
	}

	fmt.Fprintf(&out, "project: %s\n", *in.ProjectionExpression)
	fmt.Fprintf(&out, "names: %v\n", sortedNames(in.ExpressionAttributeNames))
	fmt.Fprintf(&out, "values: %s\n", renderMap(in.ExpressionAttributeValues))

	if in.Limit != nil {
		fmt.Fprintf(&out, "limit: %d\n", *in.Limit)
	}

	if in.ExclusiveStartKey != nil {
		fmt.Fprintf(&out, "start: %s\n", renderMap(in.ExclusiveStartKey))
	}

	if in.ConsistentRead != nil {
		fmt.Fprintf(&out, "consistent: %t\n", *in.ConsistentRead)
	}

	if in.ScanIndexForward != nil {
		fmt.Fprintf(&out, "forward: %t\n", *in.ScanIndexForward)
	}

	return out.String()
}

func sortedNames(names map[string]string) []string {
	out := make([]string, 0, len(names))
	for key, value := range names {
		out = append(out, key+"="+value)
	}

	sort.Strings(out)

	return out
}

func renderBatch(in *dynamodb.BatchGetItemInput) string {
	var out strings.Builder

	for table, request := range in.RequestItems {
		_ = table

		fmt.Fprintf(&out, "batch get\nconsistent: %t\nproject: %s\nnames: %v\nkeys: %d\n", *request.ConsistentRead,
			*request.ProjectionExpression, sortedNames(request.ExpressionAttributeNames), len(request.Keys))

		for _, key := range request.Keys {
			fmt.Fprintf(&out, "  %s\n", renderMap(key))
		}
	}

	return out.String()
}

// hostile is an error of the service whose text names everything that must not reach the caller.
func hostile(code string) error {
	return &smithy.GenericAPIError{
		Code: code, Message: "table secret_table key secret-flag at https://secret-host.example:8000 AKIASECRET",
	}
}

func newStore(t *testing.T, fake *fakeTable, opts ...dynamodbstore.Option) *dynamodbstore.Store {
	t.Helper()

	opts = append([]dynamodbstore.Option{dynamodbstore.WithNow(now)}, opts...)

	reader, err := dynamodbstore.New(fake, tableName, opts...)
	require.NoError(t, err)

	return reader
}

// now is the clock of the tests: the 16th of June 2099, noon.
func now() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func hourStart(h int) time.Time { return time.Date(2099, 6, 15, h, 0, 0, 0, time.UTC) }

func strAttr(value string) types.AttributeValue { return &types.AttributeValueMemberS{Value: value} }

func numAttr(value string) types.AttributeValue { return &types.AttributeValueMemberN{Value: value} }

// bucketItem is a counter as the exporter writes it, with the count as the text of a DynamoDB number.
func bucketItem(partition, flag, count string) item {
	return item{"pk": strAttr(partition), "sk": strAttr(flag), "n": numAttr(count), "exp": numAttr(farFuture)}
}

// lastItem is a last use as the exporter writes it, with no expiry.
func lastItem(set, flag string, at int64) item {
	gsk, _ := dynamoschema.LastGSK(at, flag)
	partition := dynamoschema.LastPK(set)

	return item{
		"pk": strAttr(partition), "sk": strAttr(flag), "at": numAttr(strconv.FormatInt(at, 10)),
		"gpk": strAttr(partition), "gsk": strAttr(gsk),
	}
}

func withAttr(it item, name string, value types.AttributeValue) item {
	out := make(item, len(it)+1)
	for key, held := range it {
		out[key] = held
	}

	if value == nil {
		delete(out, name)
	} else {
		out[name] = value
	}

	return out
}

// rendered is the calls of the fake, sorted: the buckets of one read run in parallel, in no fixed order.
func (f *fakeTable) rendered() string {
	f.mu.Lock()
	defer f.mu.Unlock()

	calls := slices.Clone(f.calls)
	sort.Strings(calls)

	return strings.Join(calls, "-- next call\n")
}

var _ usagetest.Seeder = (*fakeTable)(nil)

// Add writes the counters and the last use as the exporter does, leaving out what it cannot store.
func (f *fakeTable) Add(flag usage.Flag, when time.Time, count int64) {
	if !dynamoschema.HoldableFlag(flag.Key) || !dynamoschema.HoldableSet(flag.FlagSet) {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, partition := range []string{
		dynamoschema.HourPK(flag.FlagSet, when.Truncate(time.Hour)),
		dynamoschema.DayPK(flag.FlagSet, when.Truncate(24*time.Hour)),
	} {
		f.upsert(partition, flag.Key, func(held item) item {
			total, _ := intValue(held["n"])

			return bucketItem(partition, flag.Key, strconv.FormatInt(total+count, 10))
		})
	}

	partition := dynamoschema.LastPK(flag.FlagSet)

	f.upsert(partition, flag.Key, func(held item) item {
		at, _ := intValue(held["at"])

		return lastItem(flag.FlagSet, flag.Key, max(at, when.Unix()))
	})
}

func (f *fakeTable) upsert(partition, sortKey string, build func(item) item) {
	for i, held := range f.items {
		if str(held, "pk") == partition && str(held, "sk") == sortKey {
			f.items[i] = build(held)

			return
		}
	}

	f.items = append(f.items, build(nil))
}
