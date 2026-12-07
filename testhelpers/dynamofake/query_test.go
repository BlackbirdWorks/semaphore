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
	flagsTable      = "flags"
	changed         = "changed"
	valPK           = ":pk"
	valLo           = ":lo"
	flagA           = "flag#a"
	attrUpd         = "upd"
	flagB           = "flag#b"
	condPK          = "pk = :pk"
	flagC           = "flag#c"
	errNotSupported = "Query key condition not supported"
	errUnusedPrefix = "unused in expressions: keys: "
)

func schema() dynamofake.Schema {
	return dynamofake.Schema{
		HashKey: "pk", RangeKey: "sk",
		Indexes: []dynamofake.Index{{Name: changed, HashKey: "pk", RangeKey: attrUpd, KeysOnly: true}},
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
		item("v1#a", flagA, "300"), item("v1#a", flagB, ""), item("v1#a", flagC, "100"),
		item("v1#z", flagA, "50"),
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

func str(v string) *types.AttributeValueMemberS { return &types.AttributeValueMemberS{Value: v} }

func num(v string) *types.AttributeValueMemberN { return &types.AttributeValueMemberN{Value: v} }

func sortKeys(items []map[string]types.AttributeValue) []string {
	out := make([]string, 0, len(items))

	for _, it := range items {
		if text, ok := it["sk"].(*types.AttributeValueMemberS); ok {
			out = append(out, text.Value)
		}
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

func TestServer_Query(t *testing.T) {
	t.Parallel()

	partition := map[string]types.AttributeValue{valPK: str("v1#a")}

	tests := []struct {
		values     map[string]types.AttributeValue
		names      map[string]string
		start      map[string]types.AttributeValue
		name       string
		index      string
		expr       string
		wantErr    string
		wantKeys   []string
		limit      int32
		backwards  bool
		consistent bool
		wantMore   bool
	}{
		{name: "partition", expr: condPK, values: partition, wantKeys: []string{flagA, flagB, flagC}},
		{name: "partition reversed", expr: condPK, values: partition, backwards: true,
			wantKeys: []string{flagC, flagB, flagA}},
		{name: "names", expr: "#p = :pk AND begins_with(#s, :b)", names: map[string]string{"#p": "pk", "#s": "sk"},
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), ":b": str(flagB)},
			wantKeys: []string{flagB}},
		{name: "range order swapped", expr: "sk >= :lo AND pk = :pk",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), valLo: str(flagB)},
			wantKeys: []string{flagB, flagC}},
		{name: "between", expr: "pk = :pk AND sk BETWEEN :lo AND :hi",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), valLo: str(flagA), ":hi": str(flagB)},
			wantKeys: []string{flagA, flagB}},
		{name: "greater", expr: "pk = :pk AND sk > :lo",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), valLo: str(flagA)},
			wantKeys: []string{flagB, flagC}},
		{name: "less", expr: "pk = :pk AND sk < :lo",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), valLo: str(flagC)},
			wantKeys: []string{flagA, flagB}},
		{name: "less or equal", expr: "pk = :pk AND sk <= :lo",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), valLo: str(flagB)},
			wantKeys: []string{flagA, flagB}},
		{name: "limit names the next key", expr: condPK, values: partition, limit: 2,
			wantKeys: []string{flagA, flagB}, wantMore: true},
		{name: "start after b", expr: condPK, values: partition,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagB)},
			wantKeys: []string{flagC}},
		{name: "start of a reversed read", expr: condPK, values: partition, backwards: true,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagB)},
			wantKeys: []string{flagA}},
		{name: "index holds only items with upd, in upd order", index: changed, expr: condPK, values: partition,
			wantKeys: []string{flagC, flagA}},
		{name: "index from a time", index: changed, expr: "pk = :pk AND upd >= :t",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), ":t": num("101")},
			wantKeys: []string{flagA}},
		{name: "index number compares as a number", index: changed, expr: "pk = :pk AND upd > :t",
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), ":t": num("99.5e0")},
			wantKeys: []string{flagC, flagA}},
		{name: "index start key", index: changed, expr: condPK, values: partition,
			start: map[string]types.AttributeValue{
				"pk": str("v1#a"), "sk": str(flagC), attrUpd: num("100"),
			}, wantKeys: []string{flagA}},
		{name: "index refuses a consistent read", index: changed, expr: condPK, values: partition,
			consistent: true, wantErr: "Consistent reads are not supported on global secondary indexes"},
		{name: "no such index", index: "nope", expr: condPK, values: partition,
			wantErr: "The table does not have the specified index: nope"},
		{name: "not equal refused", expr: "pk = :pk AND sk <> :pk", values: partition,
			wantErr: errNotSupported},
		{name: "or refused", expr: "pk = :pk OR sk = :pk", values: partition, wantErr: errNotSupported},
		{name: "three conditions refused", expr: "pk = :pk AND sk = :pk AND sk = :pk", values: partition,
			wantErr: errNotSupported},
		{
			name:    "hash must be equality",
			expr:    "pk > :pk",
			values:  partition,
			wantErr: "Query condition missed key schema element: pk",
		},
		{
			name:    "range alone",
			expr:    "sk = :pk",
			values:  partition,
			wantErr: "Query condition missed key schema element: pk",
		},
		{name: "unused value", expr: condPK,
			values:  map[string]types.AttributeValue{valPK: str("v1#a"), ":x": str("x")},
			wantErr: errUnusedPrefix + "{:x}"},
		{name: "unused name", expr: condPK, names: map[string]string{"#x": "pk"}, values: partition,
			wantErr: errUnusedPrefix + "{#x}"},
		{name: "undefined value", expr: "pk = :nope", values: partition, wantErr: "attribute value: :nope"},
		{name: "undefined name", expr: "#n = :pk", values: partition, wantErr: "attribute name: #n"},
		{name: "begins_with of a number", expr: "pk = :pk AND begins_with(sk, :n)",
			values:  map[string]types.AttributeValue{valPK: str("v1#a"), ":n": num("1")},
			wantErr: "begins_with, operand type: N"},
		{name: "syntax", expr: "pk = :pk AND sk = ?", values: partition, wantErr: "Syntax error"},
		{
			name:    "between without and",
			expr:    "pk = :pk AND sk BETWEEN :pk :pk",
			values:  partition,
			wantErr: "expected: AND",
		},
		{name: "bad start key", expr: condPK, values: partition,
			start:   map[string]types.AttributeValue{"pk": str("v1#a")},
			wantErr: "The provided starting key is invalid"},
		{name: "bool value", expr: condPK, values: map[string]types.AttributeValue{
			valPK: &types.AttributeValueMemberBOOL{Value: true},
		}, wantErr: "Condition parameter type does not match schema type"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, client := seeded(t)

			query := &dynamodb.QueryInput{
				TableName: aws.String(flagsTable), KeyConditionExpression: aws.String(tt.expr),
				ExpressionAttributeValues: tt.values, ExpressionAttributeNames: tt.names,
				ExclusiveStartKey: tt.start, ConsistentRead: aws.Bool(tt.consistent),
			}
			if tt.index != "" {
				query.IndexName = aws.String(tt.index)
			}

			if tt.limit > 0 {
				query.Limit = aws.Int32(tt.limit)
			}

			if tt.backwards {
				query.ScanIndexForward = aws.Bool(false)
			}

			out, err := client.Query(t.Context(), query)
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
		KeyConditionExpression:    aws.String(condPK),
		ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("v1#z")},
	})
	require.NoError(t, err)
	require.Len(t, out.Items, 1)
	assert.Equal(t, map[string]types.AttributeValue{"pk": str("v1#z"), "sk": str(flagA), attrUpd: num("50")},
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

			query := &dynamodb.QueryInput{
				TableName: aws.String(flagsTable), KeyConditionExpression: aws.String(condPK),
				ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("v1#a")},
			}
			if index != "" {
				query.IndexName = aws.String(index)
			}

			var got []string

			pages := 0

			for {
				out, err := clientOn(t, srv).Query(t.Context(), query)
				require.NoError(t, err)

				got = append(got, sortKeys(out.Items)...)
				pages++

				if len(out.LastEvaluatedKey) == 0 {
					break
				}

				query.ExclusiveStartKey = out.LastEvaluatedKey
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
	query := &dynamodb.QueryInput{
		TableName: aws.String("nope"), KeyConditionExpression: aws.String(condPK),
		ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("x")},
	}

	_, err := client.Query(t.Context(), query)
	require.ErrorContains(t, err, codeNotFound)

	srv.CreateTable("nope", schema())

	query.FilterExpression = aws.String("a = :pk")
	_, err = client.Query(t.Context(), query)
	require.ErrorContains(t, err, "no Select, ProjectionExpression or FilterExpression")

	assert.Equal(t, []string{changed}, []string{requestIndex(t, srv, "", changed)})
}

// requestIndex runs a query on the index and returns the index the fake recorded.
func requestIndex(t *testing.T, srv *dynamofake.Server, table, index string) string {
	t.Helper()

	srv.CreateTable("rec", schema())

	_, err := clientOn(t, srv).Query(t.Context(), &dynamodb.QueryInput{
		TableName: aws.String("rec"), IndexName: aws.String(index), KeyConditionExpression: aws.String(condPK),
		ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("x")},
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
			KeyConditionExpression:    aws.String(condPK),
			ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("v1#a")},
		})
		require.NoError(t, err)

		return sortKeys(out.Items)
	}
	based := func() []string {
		out, err := client.Query(t.Context(), &dynamodb.QueryInput{
			TableName: aws.String(flagsTable), ConsistentRead: aws.Bool(true),
			KeyConditionExpression:    aws.String(condPK),
			ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("v1#a")},
		})
		require.NoError(t, err)

		return sortKeys(out.Items)
	}

	srv.SetIndexLag(2)
	require.NoError(t, srv.Put(flagsTable, item("v1#a", flagA, "1")))
	srv.SetIndexLag(0)
	require.NoError(t, srv.Put(flagsTable, item("v1#a", flagB, "2")))

	assert.Equal(t, []string{flagA, flagB}, based(), "the table has both at once")
	assert.Empty(t, indexed(), "b waits behind a, which waits for two reads")
	assert.Empty(t, indexed())
	assert.Equal(t, []string{flagA, flagB}, indexed(), "the third read sees them")

	srv.SetIndexLag(5)
	require.NoError(t, srv.Delete(flagsTable, `{"pk":{"S":"v1#a"},"sk":{"S":"flag#a"}}`))
	assert.Equal(t, []string{flagB}, based())
	assert.Equal(t, []string{flagA, flagB}, indexed(), "the delete is not in the index yet")

	srv.ReleaseIndex(flagsTable)
	srv.ReleaseIndex("nope")
	assert.Equal(t, []string{flagB}, indexed())
}

func TestServer_GetItem(t *testing.T) {
	t.Parallel()

	_, client := seeded(t)

	got, err := client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(flagsTable), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagB)},
	})
	require.NoError(t, err)
	assert.Equal(t, str(flagB), got.Item["sk"])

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
	require.ErrorContains(t, err, codeNotFound)

	_, err = client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(flagsTable), ProjectionExpression: aws.String("pk"),
		Key: map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagB)},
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
		keys        []map[string]types.AttributeValue
		name        string
		table       string
		wantErr     string
		wantFound   []string
		wantLeft    []string
		leaveKeys   int
		leaveCalls  int
		wantReqKeys int
	}{
		{name: "found and missing keys", keys: []map[string]types.AttributeValue{keyOf(flagA), keyOf("gone")},
			wantFound: []string{flagA}, wantReqKeys: 2},
		{name: "a hundred keys", keys: many(100), wantReqKeys: 100},
		{name: "a hundred and one", keys: many(101), wantErr: "Too many items requested"},
		{name: "duplicates", keys: []map[string]types.AttributeValue{keyOf("x"), keyOf("x")},
			wantErr: "contains duplicates"},
		{name: "a key off the schema", keys: []map[string]types.AttributeValue{{"pk": str("v1#a")}},
			wantErr: "does not match the schema"},
		{name: "no table", keys: many(1), table: "nope", wantErr: codeNotFound},
		{name: "the last keys come back", keys: []map[string]types.AttributeValue{
			keyOf(flagA), keyOf(flagB), keyOf(flagC),
		}, leaveKeys: 2, leaveCalls: 1, wantFound: []string{flagA}, wantLeft: []string{flagB, flagC},
			wantReqKeys: 3},
		{name: "leave more than asked", keys: []map[string]types.AttributeValue{keyOf(flagA)},
			leaveKeys: 5, leaveCalls: 1, wantLeft: []string{flagA}, wantReqKeys: 1},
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
				flagsTable: {Keys: []map[string]types.AttributeValue{keyOf(flagA), keyOf(flagC)}},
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
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL(), http.NoBody)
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
	assert.Equal(t, []string{flagA, flagB, flagC, flagA}, sortKeys(out.Items))

	srv.SetTable(flagsTable, `{"a":{"S":"1"}}`)

	_, err = client.Query(t.Context(), &dynamodb.QueryInput{
		TableName: aws.String(flagsTable), KeyConditionExpression: aws.String(condPK),
		ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("x")},
	})
	require.ErrorContains(t, err, codeNotFound, "a plain table is not keyed")
}

func TestServer_Throttled(t *testing.T) {
	t.Parallel()

	srv, client := seeded(t)
	srv.Fail(dynamofake.Failure{
		Status: http.StatusBadRequest, Code: "ProvisionedThroughputExceededException", Message: "slow down",
	})

	_, err := client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			flagsTable: {Keys: []map[string]types.AttributeValue{keyOf("a")}},
		},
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
