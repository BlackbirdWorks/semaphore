package dynamodbstore_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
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
	// reached is closed when barrier calls are in flight at once; with a barrier each call waits for it (or for the
	// end of its context), and peak keeps the most calls that were in flight at once.
	reached chan struct{}
	// leave is the number of the keys of a BatchGetItem that the call leaves unprocessed (from the end).
	leave func(n int, keys int) int
	// before is called at the start of each call with its number (from 1) and kind: a non-nil error is the answer.
	before func(n int, kind string) error
	items  []item
	calls  []string
	// page is the most items that a query of the table evaluates in one answer; zero is all of them.
	page     int
	mu       sync.Mutex
	peak     atomic.Int32
	inflight atomic.Int32
	barrier  int32
	nilOut   bool
	// block makes every call wait for the end of its context.
	block bool
	// boom makes every call panic.
	boom bool
	// stuck makes a query of the index answer with a LastEvaluatedKey and no item, for ever.
	stuck bool
}

var _ dynamodbstore.Client = (*fakeTable)(nil)

// strOf is the string of an attribute value.
// codeValidation is the code of an answer that is about the request, not the run.
const codeValidation = "ValidationException"

func strOf(attr types.AttributeValue) string {
	got, _ := attr.(*types.AttributeValueMemberS)
	if got == nil {
		return ""
	}

	return got.Value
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
	ctx context.Context, params *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	err := f.enter(ctx, "query", renderQuery(params))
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

	indexed := params.IndexName != nil

	if indexed && !hasIndexKeys(params.ExclusiveStartKey) {
		return nil, errStartKey
	}

	rows := f.queryRows(params)

	limit := len(rows)
	if params.Limit != nil {
		limit = min(limit, int(*params.Limit))
	}

	if !indexed && f.page > 0 {
		limit = min(limit, f.page)
	}

	evaluated := rows[:limit]
	out := &dynamodb.QueryOutput{}

	if limit < len(rows) || (params.Limit != nil && limit == int(*params.Limit)) {
		last := evaluated[len(evaluated)-1]
		out.LastEvaluatedKey = item{"pk": last["pk"], "sk": last["sk"]}

		if indexed {
			out.LastEvaluatedKey["gpk"], out.LastEvaluatedKey["gsk"] = last["gpk"], last["gsk"]
		}
	}

	out.Items = live(evaluated, params)

	return out, nil
}

// errStartKey is the refusal of a start key of an index query that lacks a key of the table or of the index (DynamoDB
// answers ValidationException); refusing it here ends a mutated adapter at once instead of looping over one page.
var errStartKey = errors.New("fake: the start key of an index query lacks a key")

// hasIndexKeys reports that the start key is none, or holds the keys of the table and of the index.
func hasIndexKeys(start item) bool {
	if start == nil {
		return true
	}

	for _, name := range []string{"pk", "sk", "gpk", "gsk"} {
		if _, ok := start[name]; !ok {
			return false
		}
	}

	return true
}

// live is the evaluated items that pass the filter of the query (when it has one): no expiry, or one in the future.
func live(evaluated []item, params *dynamodb.QueryInput) []item {
	now, _ := intValue(params.ExpressionAttributeValues[":now"])

	var out []item

	for _, held := range evaluated {
		_, hasExp := held["exp"]
		exp, isNumber := intValue(held["exp"])

		if params.FilterExpression != nil && hasExp && (!isNumber || exp <= now) {
			continue
		}

		out = append(out, held)
	}

	return out
}

func (f *fakeTable) BatchGetItem(
	ctx context.Context, params *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	err := f.enter(ctx, "batch", renderBatch(params))
	if err != nil {
		return nil, err
	}

	if f.nilOut {
		var none *dynamodb.BatchGetItemOutput

		return none, nil
	}

	request := params.RequestItems[tableName]
	seen := map[string]bool{}

	if len(request.Keys) > 100 {
		return nil, &smithy.GenericAPIError{Code: codeValidation, Message: "too many keys"}
	}

	for _, key := range request.Keys {
		id := str(key, "pk") + "\x00" + str(key, "sk")
		if seen[id] {
			return nil, &smithy.GenericAPIError{Code: codeValidation, Message: "duplicate key"}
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
	case *types.AttributeValueMemberM:
		return renderMap(value.Value)
	}

	return "?"
}

func renderMap(values map[string]types.AttributeValue) string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	parts := make([]string, len(keys))
	for i, key := range keys {
		parts[i] = key + "=" + text(values[key])
	}

	return "{" + strings.Join(parts, " ") + "}"
}

func renderQuery(params *dynamodb.QueryInput) string {
	var out strings.Builder

	_, _ = fmt.Fprint(&out, "query\n")

	if params.IndexName != nil {
		fmt.Fprintf(&out, "index: %s\n", *params.IndexName)
	}

	fmt.Fprintf(&out, "key: %s\n", *params.KeyConditionExpression)

	if params.FilterExpression != nil {
		fmt.Fprintf(&out, "filter: %s\n", *params.FilterExpression)
	}

	fmt.Fprintf(&out, "project: %s\n", *params.ProjectionExpression)
	fmt.Fprintf(&out, "names: %v\n", sortedNames(params.ExpressionAttributeNames))
	fmt.Fprintf(&out, "values: %s\n", renderMap(params.ExpressionAttributeValues))

	if params.Limit != nil {
		fmt.Fprintf(&out, "limit: %d\n", *params.Limit)
	}

	if params.ExclusiveStartKey != nil {
		fmt.Fprintf(&out, "start: %s\n", renderMap(params.ExclusiveStartKey))
	}

	if params.ConsistentRead != nil {
		fmt.Fprintf(&out, "consistent: %t\n", *params.ConsistentRead)
	}

	if params.ScanIndexForward != nil {
		fmt.Fprintf(&out, "forward: %t\n", *params.ScanIndexForward)
	}

	return out.String()
}

func sortedNames(names map[string]string) []string {
	out := make([]string, 0, len(names))
	for key, value := range names {
		out = append(out, key+"="+value)
	}

	slices.Sort(out)

	return out
}

func renderBatch(params *dynamodb.BatchGetItemInput) string {
	var out strings.Builder

	for table, request := range params.RequestItems {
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
		Code: code,
		Message: "table secret_table key secret-flag at https://secret-host.example:8000 " + testsecret.Decode(
			"QUtJQVNFQ1JFVA==",
		),
	}
}

func newStore(t *testing.T, fake *fakeTable, opts ...dynamodbstore.Option) *dynamodbstore.Store {
	t.Helper()

	opts = append([]dynamodbstore.Option{dynamodbstore.WithNow(now), dynamodbstore.WithTable(tableName)}, opts...)

	reader, err := dynamodbstore.New(fake, opts...)
	require.NoError(t, err)

	return reader
}

// now is the clock of the tests: the 16th of June 2099, noon.
func now() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func hourStart(h int) time.Time { return time.Date(2099, 6, 15, h, 0, 0, 0, time.UTC) }

func strAttr(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func numAttr(value string) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: value}
}

// writerA and writerB are the writer parts of two exporters.
const (
	writerA = "aaaaaaaaaaaaaaaaaaaaaaaa00000000"
	writerB = "bbbbbbbbbbbbbbbbbbbbbbbb00000000"
)

// bucketItem is the counter of one writer (writerA) as the exporter writes it, with the count as the text of a
// DynamoDB number. The partition is the base of the bucket (the key of [dynamoschema.HourPK] with no shard, see
// [hourBase]): the item goes to the shard of the flag.
func bucketItem(base, flag, count string) item {
	return writerItem(base, flag, writerA, count)
}

// hourBase is the key of the hour at start of the counters, without its shard: the end of the key of a partition.
func hourBase(set string, start time.Time) string { return dynamoschema.HourPK(set, start, "") }

// dayBase is the key of the day of the counters, without its shard.
func dayBase(set string, start time.Time) string { return dynamoschema.DayPK(set, start, "") }

// writerItem is the packed counter of the given writer with one flag in its map.
func writerItem(base, flag, writer, count string) item {
	return packed(base, flag, writer, numAttr(count))
}

// packed is an item of the shard of the flag whose map holds the one entry given (a number, or a damaged value).
func packed(base, flag, writer string, entry types.AttributeValue) item {
	return item{
		"pk": strAttr(base + dynamoschema.Shard(flag)), "sk": strAttr(dynamoschema.CounterSK(writer, 0)),
		"c": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{flag: entry}}, "v": numAttr("1"),
		"exp": numAttr(farFuture),
	}
}

// legacyItem is a counter that earlier versions wrote: the sort key is the flag key, all writers shared the item.
func legacyItem(partition, flag, count string) item {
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

// withEntry is the item with the flag set to the count in its map (a new item when held is nil).
func withEntry(held item, base, flag, count string) item {
	out := writerItem(base, flag, writerA, count)

	if packed, ok := held["c"].(*types.AttributeValueMemberM); ok {
		entries := maps.Clone(packed.Value)
		entries[flag] = numAttr(count)
		out["c"] = &types.AttributeValueMemberM{Value: entries}
	}

	return out
}

func withAttr(held item, name string, value types.AttributeValue) item {
	out := maps.Clone(held)

	if value == nil {
		delete(out, name)
	} else {
		out[name] = value
	}

	return out
}

var _ usagetest.Seeder = (*fakeTable)(nil)

// Add writes the counters and the last use as the exporter does, leaving out what it cannot store.
func (f *fakeTable) Add(flag usage.Flag, when time.Time, count int64) {
	if !dynamoschema.HoldableFlag(flag.Key) || !dynamoschema.HoldableSet(flag.FlagSet) {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, base := range []string{
		hourBase(flag.FlagSet, when.Truncate(time.Hour)),
		dayBase(flag.FlagSet, when.Truncate(24*time.Hour)),
	} {
		partition := base + dynamoschema.Shard(flag.Key)

		f.upsert(partition, writerA, func(held item) item {
			total := int64(0)
			if packed, ok := held["c"].(*types.AttributeValueMemberM); ok {
				total, _ = intValue(packed.Value[flag.Key])
			}

			return withEntry(held, base, flag.Key, strconv.FormatInt(total+count, 10))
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

func (f *fakeTable) enter(ctx context.Context, kind, text string) error {
	// a real client sends nothing for a call whose context has ended: it is not a call that reached the table
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("not sent: %w", err)
	}

	f.mu.Lock()
	f.calls = append(f.calls, text)
	count := len(f.calls)
	before, block, boom := f.before, f.block, f.boom
	f.mu.Unlock()

	if boom {
		panic("client crashed")
	}

	if block {
		<-ctx.Done()

		return fmt.Errorf("blocked: %w", ctx.Err())
	}

	err := f.hold(ctx)
	if err != nil {
		return err
	}

	if before != nil {
		return before(count, kind)
	}

	return nil
}

// hold counts the calls in flight at once and, with a barrier, holds each one until that many are in flight.
func (f *fakeTable) hold(ctx context.Context) error {
	now := f.inflight.Add(1)
	defer f.inflight.Add(-1)

	for {
		old := f.peak.Load()
		if now <= old || f.peak.CompareAndSwap(old, now) {
			break
		}
	}

	if f.barrier == 0 {
		return nil
	}

	if now >= f.barrier {
		f.mu.Lock()
		select {
		case <-f.reached:
		default:
			close(f.reached)
		}
		f.mu.Unlock()
	}

	select {
	case <-f.reached:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("held: %w", ctx.Err())
	}
}

// sent is the rendered calls, in no fixed order (the calls of one read run in parallel).
func (f *fakeTable) sent() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.calls)
}

// rendered is the calls of the fake, sorted: the buckets of one read run in parallel, in no fixed order.
func (f *fakeTable) rendered() string {
	f.mu.Lock()
	defer f.mu.Unlock()

	calls := slices.Clone(f.calls)
	slices.Sort(calls)

	return strings.Join(calls, "-- next call\n")
}

// errRefused is the failure of a connection that was refused, with an address in its text.
var errRefused = errors.New("dial tcp secret-host.example:8000: refused")

// passed hands the error of a call on, wrapped, so that it keeps its class and a nil stays nil.
func passed(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%w", err)
}

// queryRows is the items of the key condition of the query, in key order, after its start key.
func (f *fakeTable) queryRows(params *dynamodb.QueryInput) []item {
	partition := strOf(params.ExpressionAttributeValues[":p"])
	indexed := params.IndexName != nil

	var rows []item

	for _, held := range f.items {
		inIndex := indexed && str(held, "gpk") == partition &&
			str(held, "gsk") < strOf(params.ExpressionAttributeValues[":end"])
		inTable := !indexed && str(held, "pk") == partition

		if inIndex || inTable {
			rows = append(rows, held)
		}
	}

	order := func(held item) string {
		if indexed {
			return indexKey(held)
		}

		return str(held, "sk")
	}

	slices.SortFunc(rows, func(left, right item) int { return strings.Compare(order(left), order(right)) })

	if start := params.ExclusiveStartKey; start != nil {
		rows = slices.DeleteFunc(rows, func(held item) bool { return order(held) <= order(start) })
	}

	return rows
}

// countsNow is the clock of the rows that read counts from packed items: the 15th of June 2099, half past one, when
// the buckets of the first hours of the day are younger than the first pass of the roll-up (aggregates have rows of
// their own).
func countsNow() time.Time { return time.Date(2099, 6, 15, 1, 30, 0, 0, time.UTC) }

func newCountsStore(t *testing.T, fake *fakeTable) *dynamodbstore.Store {
	t.Helper()

	return newStore(t, fake, dynamodbstore.WithNow(countsNow))
}
