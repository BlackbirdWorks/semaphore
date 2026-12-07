package dynamofake_test

import (
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

const (
	flagsTable = "flags"
	changed    = "changed"
)

func schema() dynamofake.Schema {
	return dynamofake.Schema{
		HashKey: "pk", RangeKey: "sk",
		Indexes: []dynamofake.Index{{Name: changed, HashKey: "pk", RangeKey: "upd", KeysOnly: true}},
	}
}

// item is a flag item; upd is empty for an item that is not in the sparse index.
func item(pk, sk, upd string) string {
	if upd == "" {
		return fmt.Sprintf(`{"pk":{"S":%q},"sk":{"S":%q},"def":{"M":{}}}`, pk, sk)
	}

	return fmt.Sprintf(`{"pk":{"S":%q},"sk":{"S":%q},"upd":{"N":%q},"def":{"M":{}}}`, pk, sk, upd)
}

// seeded is a fake with a keyed table: three items of file a (b has no upd) and one of file z.
func seeded(t *testing.T) (*dynamofake.Server, *dynamodb.Client) {
	t.Helper()

	srv := dynamofake.New(t)
	srv.CreateTable(flagsTable, schema())

	for _, it := range []string{
		item("v1#a", "flag#a", "300"), item("v1#a", "flag#b", ""), item("v1#a", "flag#c", "100"),
		item("v1#z", "flag#a", "50"),
	} {
		require.NoError(t, srv.Put(flagsTable, it))
	}

	return srv, clientOn(t, srv)
}

func clientOn(t *testing.T, srv *dynamofake.Server) *dynamodb.Client {
	t.Helper()

	return dynamodb.New(dynamodb.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(srv.URL()),
		Credentials:      credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
		HTTPClient:       &http.Client{Transport: dynamofake.Transport(t)},
		RetryMaxAttempts: 1,
	})
}

func str(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

func num(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }

func sortKeys(items []map[string]types.AttributeValue) []string {
	var out []string

	for _, it := range items {
		out = append(out, it["sk"].(*types.AttributeValueMemberS).Value)
	}

	return out
}

func TestServer_Query(t *testing.T) {
	t.Parallel()

	partition := map[string]types.AttributeValue{":pk": str("v1#a")}

	tests := []struct {
		name       string
		index      string
		expr       string
		values     map[string]types.AttributeValue
		names      map[string]string
		start      map[string]types.AttributeValue
		limit      int32
		backwards  bool
		consistent bool
		wantKeys   []string
		wantErr    string
		wantMore   bool
	}{
		{name: "partition", expr: "pk = :pk", values: partition, wantKeys: []string{"flag#a", "flag#b", "flag#c"}},
		{name: "partition reversed", expr: "pk = :pk", values: partition, backwards: true,
			wantKeys: []string{"flag#c", "flag#b", "flag#a"}},
		{name: "names", expr: "#p = :pk AND begins_with(#s, :b)", names: map[string]string{"#p": "pk", "#s": "sk"},
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":b": str("flag#b")},
			wantKeys: []string{"flag#b"}},
		{name: "range order swapped", expr: "sk >= :lo AND pk = :pk",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":lo": str("flag#b")},
			wantKeys: []string{"flag#b", "flag#c"}},
		{name: "between", expr: "pk = :pk AND sk BETWEEN :lo AND :hi",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":lo": str("flag#a"), ":hi": str("flag#b")},
			wantKeys: []string{"flag#a", "flag#b"}},
		{name: "greater", expr: "pk = :pk AND sk > :lo",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":lo": str("flag#a")},
			wantKeys: []string{"flag#b", "flag#c"}},
		{name: "less", expr: "pk = :pk AND sk < :lo",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":lo": str("flag#c")},
			wantKeys: []string{"flag#a", "flag#b"}},
		{name: "less or equal", expr: "pk = :pk AND sk <= :lo",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":lo": str("flag#b")},
			wantKeys: []string{"flag#a", "flag#b"}},
		{name: "limit names the next key", expr: "pk = :pk", values: partition, limit: 2,
			wantKeys: []string{"flag#a", "flag#b"}, wantMore: true},
		{name: "start after b", expr: "pk = :pk", values: partition,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str("flag#b")},
			wantKeys: []string{"flag#c"}},
		{name: "start of a reversed read", expr: "pk = :pk", values: partition, backwards: true,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str("flag#b")},
			wantKeys: []string{"flag#a"}},
		{name: "index holds only items with upd, in upd order", index: changed, expr: "pk = :pk", values: partition,
			wantKeys: []string{"flag#c", "flag#a"}},
		{name: "index from a time", index: changed, expr: "pk = :pk AND upd >= :t",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":t": num("101")},
			wantKeys: []string{"flag#a"}},
		{name: "index number compares as a number", index: changed, expr: "pk = :pk AND upd > :t",
			values:   map[string]types.AttributeValue{":pk": str("v1#a"), ":t": num("99.5e0")},
			wantKeys: []string{"flag#c", "flag#a"}},
		{name: "index start key", index: changed, expr: "pk = :pk", values: partition,
			start: map[string]types.AttributeValue{
				"pk": str("v1#a"), "sk": str("flag#c"), "upd": num("100"),
			}, wantKeys: []string{"flag#a"}},
		{name: "index refuses a consistent read", index: changed, expr: "pk = :pk", values: partition,
			consistent: true, wantErr: "Consistent reads are not supported on global secondary indexes"},
		{name: "no such index", index: "nope", expr: "pk = :pk", values: partition,
			wantErr: "The table does not have the specified index: nope"},
		{name: "not equal refused", expr: "pk = :pk AND sk <> :pk", values: partition,
			wantErr: "Query key condition not supported"},
		{name: "or refused", expr: "pk = :pk OR sk = :pk", values: partition, wantErr: "Query key condition not supported"},
		{name: "three conditions refused", expr: "pk = :pk AND sk = :pk AND sk = :pk", values: partition,
			wantErr: "Query key condition not supported"},
		{name: "hash must be equality", expr: "pk > :pk", values: partition, wantErr: "Query condition missed key schema element: pk"},
		{name: "range alone", expr: "sk = :pk", values: partition, wantErr: "Query condition missed key schema element: pk"},
		{name: "unused value", expr: "pk = :pk",
			values:  map[string]types.AttributeValue{":pk": str("v1#a"), ":x": str("x")},
			wantErr: "unused in expressions: keys: {:x}"},
		{name: "unused name", expr: "pk = :pk", names: map[string]string{"#x": "pk"}, values: partition,
			wantErr: "unused in expressions: keys: {#x}"},
		{name: "undefined value", expr: "pk = :nope", values: partition, wantErr: "attribute value: :nope"},
		{name: "undefined name", expr: "#n = :pk", values: partition, wantErr: "attribute name: #n"},
		{name: "begins_with of a number", expr: "pk = :pk AND begins_with(sk, :n)",
			values:  map[string]types.AttributeValue{":pk": str("v1#a"), ":n": num("1")},
			wantErr: "begins_with, operand type: N"},
		{name: "syntax", expr: "pk = :pk AND sk = ?", values: partition, wantErr: "Syntax error"},
		{name: "between without and", expr: "pk = :pk AND sk BETWEEN :pk :pk", values: partition, wantErr: "expected: AND"},
		{name: "bad start key", expr: "pk = :pk", values: partition,
			start:   map[string]types.AttributeValue{"pk": str("v1#a")},
			wantErr: "The provided starting key is invalid"},
		{name: "bool value", expr: "pk = :pk", values: map[string]types.AttributeValue{
			":pk": &types.AttributeValueMemberBOOL{Value: true},
		}, wantErr: "Condition parameter type does not match schema type"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, client := seeded(t)

			in := &dynamodb.QueryInput{
				TableName: aws.String(flagsTable), KeyConditionExpression: aws.String(tt.expr),
				ExpressionAttributeValues: tt.values, ExpressionAttributeNames: tt.names,
				ExclusiveStartKey: tt.start, ConsistentRead: aws.Bool(tt.consistent),
			}
			if tt.index != "" {
				in.IndexName = aws.String(tt.index)
			}

			if tt.limit > 0 {
				in.Limit = aws.Int32(tt.limit)
			}

			if tt.backwards {
				in.ScanIndexForward = aws.Bool(false)
			}

			out, err := client.Query(t.Context(), in)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantKeys, sortKeys(out.Items))
			assert.Equal(t, tt.wantMore, len(out.LastEvaluatedKey) > 0)
		})
	}
}

func TestServer_Query_KeysOnlyIndex(t *testing.T) {
	t.Parallel()

	_, client := seeded(t)

	out, err := client.Query(t.Context(), &dynamodb.QueryInput{
		TableName: aws.String(flagsTable), IndexName: aws.String(changed),
		KeyConditionExpression:    aws.String("pk = :pk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("v1#z")},
	})
	require.NoError(t, err)
	require.Len(t, out.Items, 1)
	assert.Equal(t, map[string]types.AttributeValue{"pk": str("v1#z"), "sk": str("flag#a"), "upd": num("50")},
		out.Items[0])
}

func TestServer_Query_Pages(t *testing.T) {
	t.Parallel()

	for _, index := range []string{"", changed} {
		t.Run("index="+index, func(t *testing.T) {
			t.Parallel()

			srv := dynamofake.New(t)
			srv.CreateTable(flagsTable, schema())
			srv.SetPageSize(2)

			for i := range 5 {
				require.NoError(t, srv.Put(flagsTable, item("v1#a", "flag#"+strconv.Itoa(i), strconv.Itoa(10+i))))
			}

			in := &dynamodb.QueryInput{
				TableName: aws.String(flagsTable), KeyConditionExpression: aws.String("pk = :pk"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("v1#a")},
			}
			if index != "" {
				in.IndexName = aws.String(index)
			}

			var got []string

			pages := 0

			for {
				out, err := clientOn(t, srv).Query(t.Context(), in)
				require.NoError(t, err)

				got = append(got, sortKeys(out.Items)...)
				pages++

				if len(out.LastEvaluatedKey) == 0 {
					break
				}

				in.ExclusiveStartKey = out.LastEvaluatedKey
			}

			assert.Equal(t, []string{"flag#0", "flag#1", "flag#2", "flag#3", "flag#4"}, got)
			assert.Equal(t, 3, pages)
		})
	}
}

func TestServer_Query_Table(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	client := clientOn(t, srv)
	in := &dynamodb.QueryInput{
		TableName: aws.String("nope"), KeyConditionExpression: aws.String("pk = :pk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("x")},
	}

	_, err := client.Query(t.Context(), in)
	require.ErrorContains(t, err, "ResourceNotFoundException")

	srv.CreateTable("nope", schema())

	in.FilterExpression = aws.String("a = :pk")
	_, err = client.Query(t.Context(), in)
	require.ErrorContains(t, err, "no Select, ProjectionExpression or FilterExpression")

	assert.Equal(t, []string{changed}, []string{requestIndex(t, srv, "", changed)})
}

// requestIndex runs a query on the index and returns the index the fake recorded.
func requestIndex(t *testing.T, srv *dynamofake.Server, table, index string) string {
	t.Helper()

	srv.CreateTable("rec", schema())

	_, err := clientOn(t, srv).Query(t.Context(), &dynamodb.QueryInput{
		TableName: aws.String("rec"), IndexName: aws.String(index), KeyConditionExpression: aws.String("pk = :pk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("x")},
	})
	require.NoError(t, err)

	reqs := srv.Requests()

	return reqs[len(reqs)-1].Index + table
}

func TestServer_IndexLag(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.CreateTable(flagsTable, schema())
	client := clientOn(t, srv)

	indexed := func() []string {
		out, err := client.Query(t.Context(), &dynamodb.QueryInput{
			TableName: aws.String(flagsTable), IndexName: aws.String(changed),
			KeyConditionExpression:    aws.String("pk = :pk"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("v1#a")},
		})
		require.NoError(t, err)

		return sortKeys(out.Items)
	}
	based := func() []string {
		out, err := client.Query(t.Context(), &dynamodb.QueryInput{
			TableName: aws.String(flagsTable), ConsistentRead: aws.Bool(true),
			KeyConditionExpression:    aws.String("pk = :pk"),
			ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("v1#a")},
		})
		require.NoError(t, err)

		return sortKeys(out.Items)
	}

	srv.SetIndexLag(2)
	require.NoError(t, srv.Put(flagsTable, item("v1#a", "flag#a", "1")))
	srv.SetIndexLag(0)
	require.NoError(t, srv.Put(flagsTable, item("v1#a", "flag#b", "2")))

	assert.Equal(t, []string{"flag#a", "flag#b"}, based(), "the table has both at once")
	assert.Empty(t, indexed(), "b waits behind a, which waits for two reads")
	assert.Empty(t, indexed())
	assert.Equal(t, []string{"flag#a", "flag#b"}, indexed(), "the third read sees them")

	srv.SetIndexLag(5)
	require.NoError(t, srv.Delete(flagsTable, `{"pk":{"S":"v1#a"},"sk":{"S":"flag#a"}}`))
	assert.Equal(t, []string{"flag#b"}, based())
	assert.Equal(t, []string{"flag#a", "flag#b"}, indexed(), "the delete is not in the index yet")

	srv.ReleaseIndex(flagsTable)
	srv.ReleaseIndex("nope")
	assert.Equal(t, []string{"flag#b"}, indexed())
}

func TestServer_GetItem(t *testing.T) {
	t.Parallel()

	_, client := seeded(t)

	got, err := client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(flagsTable), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str("flag#b")},
	})
	require.NoError(t, err)
	assert.Equal(t, str("flag#b"), got.Item["sk"])

	got, err = client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(flagsTable), Key: map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str("none")},
	})
	require.NoError(t, err)
	assert.Empty(t, got.Item)

	_, err = client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(flagsTable), Key: map[string]types.AttributeValue{"pk": str("v1#a")},
	})
	require.ErrorContains(t, err, "does not match the schema")

	_, err = client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String("nope"), Key: map[string]types.AttributeValue{"pk": str("v1#a")},
	})
	require.ErrorContains(t, err, "ResourceNotFoundException")

	_, err = client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(flagsTable), ProjectionExpression: aws.String("pk"),
		Key: map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str("flag#b")},
	})
	require.ErrorContains(t, err, "no ProjectionExpression")
}

func keyOf(sk string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(sk)}
}

func TestServer_BatchGetItem(t *testing.T) {
	t.Parallel()

	many := func(count int) []map[string]types.AttributeValue {
		keys := make([]map[string]types.AttributeValue, 0, count)
		for i := range count {
			keys = append(keys, keyOf("flag#"+strconv.Itoa(i)))
		}

		return keys
	}

	tests := []struct {
		name        string
		keys        []map[string]types.AttributeValue
		table       string
		leaveKeys   int
		leaveCalls  int
		wantFound   []string
		wantLeft    []string
		wantErr     string
		wantReqKeys int
	}{
		{name: "found and missing keys", keys: []map[string]types.AttributeValue{keyOf("flag#a"), keyOf("gone")},
			wantFound: []string{"flag#a"}, wantReqKeys: 2},
		{name: "a hundred keys", keys: many(100), wantReqKeys: 100},
		{name: "a hundred and one", keys: many(101), wantErr: "Too many items requested"},
		{name: "duplicates", keys: []map[string]types.AttributeValue{keyOf("x"), keyOf("x")},
			wantErr: "contains duplicates"},
		{name: "a key off the schema", keys: []map[string]types.AttributeValue{{"pk": str("v1#a")}},
			wantErr: "does not match the schema"},
		{name: "no table", keys: many(1), table: "nope", wantErr: "ResourceNotFoundException"},
		{name: "the last keys come back", keys: []map[string]types.AttributeValue{
			keyOf("flag#a"), keyOf("flag#b"), keyOf("flag#c"),
		}, leaveKeys: 2, leaveCalls: 1, wantFound: []string{"flag#a"}, wantLeft: []string{"flag#b", "flag#c"},
			wantReqKeys: 3},
		{name: "leave more than asked", keys: []map[string]types.AttributeValue{keyOf("flag#a")},
			leaveKeys: 5, leaveCalls: 1, wantLeft: []string{"flag#a"}, wantReqKeys: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, client := seeded(t)
			srv.LeaveUnprocessed(tt.leaveKeys, tt.leaveCalls)

			table := flagsTable
			if tt.table != "" {
				table = tt.table
			}

			out, err := client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
				RequestItems: map[string]types.KeysAndAttributes{
					table: {Keys: tt.keys, ConsistentRead: aws.Bool(true)},
				},
			})
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantFound, sortKeys(out.Responses[flagsTable]))
			assert.Equal(t, tt.wantLeft, sortKeys(unprocessed(out)))

			reqs := srv.Requests()
			assert.Equal(t, tt.wantReqKeys, reqs[len(reqs)-1].Keys)
			assert.True(t, reqs[len(reqs)-1].ConsistentRead)
		})
	}
}

func unprocessed(out *dynamodb.BatchGetItemOutput) []map[string]types.AttributeValue {
	return out.UnprocessedKeys[flagsTable].Keys
}

func TestServer_BatchGetItem_UnprocessedForKCalls(t *testing.T) {
	t.Parallel()

	srv, client := seeded(t)
	srv.LeaveUnprocessed(1, 2)

	call := func() *dynamodb.BatchGetItemOutput {
		out, err := client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
			RequestItems: map[string]types.KeysAndAttributes{
				flagsTable: {Keys: []map[string]types.AttributeValue{keyOf("flag#a"), keyOf("flag#c")}},
			},
		})
		require.NoError(t, err)

		return out
	}

	assert.Len(t, unprocessed(call()), 1)
	assert.Len(t, unprocessed(call()), 1)

	third := call()
	assert.Empty(t, third.UnprocessedKeys)
	assert.Len(t, third.Responses[flagsTable], 2)
}

func TestServer_Date(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	date := func(body string) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL(), nil)
		require.NoError(t, err)

		req.Header.Set("X-Amz-Target", scanTarget)

		_ = body

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)

		defer func() { _ = resp.Body.Close() }()

		return resp.Header.Get("Date")
	}

	assert.Equal(t, "Thu, 01 Jan 2026 00:00:00 GMT", date(""), "the start, on an error answer")

	srv.SetDate(time.Date(2027, time.March, 4, 5, 6, 7, 0, time.UTC))
	assert.Equal(t, "Thu, 04 Mar 2027 05:06:07 GMT", date(""))

	srv.AdvanceDate(90 * time.Second)
	assert.Equal(t, "Thu, 04 Mar 2027 05:07:37 GMT", date(""))
}

func TestServer_Seeding(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)

	require.ErrorIs(t, srv.Put("nope", item("a", "b", "")), dynamofake.ErrNoTable)
	require.ErrorIs(t, srv.Delete("nope", `{}`), dynamofake.ErrNoTable)

	srv.CreateTable(flagsTable, schema())

	for _, bad := range []string{`{`, `{"pk":{"S":"a"}}`, `{"pk":{"BOOL":true},"sk":{"S":"b"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"BOOL":true}}`, `{"pk":{"S":"a"},"sk":{"N":"x"}}`} {
		require.ErrorIs(t, srv.Put(flagsTable, bad), dynamofake.ErrBadItem, bad)
	}

	require.ErrorIs(t, srv.Delete(flagsTable, `{`), dynamofake.ErrBadItem)
	require.ErrorIs(t, srv.Delete(flagsTable, `{"pk":{"S":"a"}}`), dynamofake.ErrBadItem)
	require.NoError(t, srv.Delete(flagsTable, `{"pk":{"S":"a"},"sk":{"S":"b"}}`), "an absent item is no error")
}

func TestServer_ScanOfAKeyedTable(t *testing.T) {
	t.Parallel()

	srv, client := seeded(t)

	out, err := client.Scan(t.Context(), &dynamodb.ScanInput{TableName: aws.String(flagsTable)})
	require.NoError(t, err)
	assert.Equal(t, []string{"flag#a", "flag#b", "flag#c", "flag#a"}, sortKeys(out.Items))

	srv.SetTable(flagsTable, `{"a":{"S":"1"}}`)

	_, err = client.Query(t.Context(), &dynamodb.QueryInput{
		TableName: aws.String(flagsTable), KeyConditionExpression: aws.String("pk = :pk"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":pk": str("x")},
	})
	require.ErrorContains(t, err, "ResourceNotFoundException", "a plain table is not keyed")
}

func TestServer_Throttled(t *testing.T) {
	t.Parallel()

	srv, client := seeded(t)
	srv.Fail(dynamofake.Failure{
		Status: http.StatusBadRequest, Code: "ProvisionedThroughputExceededException", Message: "slow down",
	})

	_, err := client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{flagsTable: {Keys: []map[string]types.AttributeValue{keyOf("a")}}},
	})
	require.ErrorContains(t, err, "ProvisionedThroughputExceededException")
}

func TestServer_BatchGetItem_NoKeys(t *testing.T) {
	t.Parallel()

	srv, _ := seeded(t)
	status, body := call(t, srv, "DynamoDB_20120810.BatchGetItem", signed,
		`{"RequestItems":{"flags":{"Keys":[]}}}`)

	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, body, "Member must have length greater than or equal to 1")
}
