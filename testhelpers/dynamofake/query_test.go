package dynamofake_test

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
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
	errNotSupported = "The fake does not support"
	codeNotFound    = "ResourceNotFoundException"
	errBadStart     = "The provided starting key is invalid"
	errMissedKey    = "Query condition missed key schema element: pk"
	flagN           = "flag#"
	errTypeMismatch = "Condition parameter type does not match schema type"
	errUnusedPrefix = "unused in expressions: keys: "
)

func schema() *dynamofake.Schema {
	return &dynamofake.Schema{
		HashKey: "pk", HashType: dynamofake.TypeS, RangeKey: "sk", RangeType: dynamofake.TypeS,
		Indexes: []dynamofake.Index{{
			Name: changed, HashKey: "pk", HashType: dynamofake.TypeS, RangeKey: attrUpd, RangeType: dynamofake.TypeN,
			KeysOnly: true,
		}},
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
		Credentials:      credentials.NewStaticCredentialsProvider(testsecret.Decode("QUtJQVRFU1Q="), "secret", ""),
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
	withLo := func(lo types.AttributeValue) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{valPK: str("v1#a"), valLo: lo}
	}

	tests := []struct {
		values     map[string]types.AttributeValue
		names      map[string]string
		start      map[string]types.AttributeValue
		limit      *int32
		name       string
		index      string
		expr       string
		wantErr    string
		wantKeys   []string
		backwards  bool
		consistent bool
		wantMore   bool
	}{
		{name: "partition", expr: condPK, values: partition, wantKeys: []string{flagA, flagB, flagC}},
		{
			name: "partition reversed", expr: condPK, values: partition, backwards: true,
			wantKeys: []string{flagC, flagB, flagA},
		},
		{
			name: "names and begins_with", expr: "#p = :pk AND begins_with(#s, :b)",
			names:    map[string]string{"#p": "pk", "#s": "sk"},
			values:   map[string]types.AttributeValue{valPK: str("v1#a"), ":b": str(flagB)},
			wantKeys: []string{flagB},
		},
		{
			name: "lower case and", expr: "pk = :pk and sk >= :lo", values: withLo(str(flagB)),
			wantKeys: []string{flagB, flagC},
		},
		{
			name: "greater", expr: "pk = :pk AND sk > :lo", values: withLo(str(flagA)),
			wantKeys: []string{flagB, flagC},
		},
		{name: "equal", expr: "pk = :pk AND sk = :lo", values: withLo(str(flagB)), wantKeys: []string{flagB}},
		{
			name: "limit names the next key", expr: condPK, values: partition, limit: aws.Int32(2),
			wantKeys: []string{flagA, flagB}, wantMore: true,
		},
		{
			name: "start after b", expr: condPK, values: partition,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagB)},
			wantKeys: []string{flagC},
		},
		{
			name: "start of a reversed read", expr: condPK, values: partition, backwards: true,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagB)},
			wantKeys: []string{flagA},
		},
		{
			name: "index holds only items with upd, in upd order", index: changed, expr: condPK, values: partition,
			wantKeys: []string{flagC, flagA},
		},
		{
			name: "index from a time", index: changed, expr: "pk = :pk AND upd >= :lo", values: withLo(num("101")),
			wantKeys: []string{flagA},
		},
		{
			name: "index number compares as a number", index: changed, expr: "pk = :pk AND upd > :lo",
			values: withLo(num("99.5e0")), wantKeys: []string{flagC, flagA},
		},
		{
			name: "index refuses a consistent read", index: changed, expr: condPK, values: partition,
			consistent: true, wantErr: "Consistent reads are not supported on global secondary indexes",
		},
		{
			name: "no such index", index: "nope", expr: condPK, values: partition,
			wantErr: "The table does not have the specified index: nope",
		},
		{name: "less refused", expr: "pk = :pk AND sk < :lo", values: withLo(str(flagC)), wantErr: errNotSupported},
		{
			name: "between refused", expr: "pk = :pk AND sk BETWEEN :lo AND :lo", values: withLo(str(flagC)),
			wantErr: errNotSupported,
		},
		{
			name: "parentheses refused", expr: "(pk = :pk) AND (sk = :lo)", values: withLo(str(flagC)),
			wantErr: errNotSupported,
		},
		{
			name: "the order swapped is refused", expr: "sk >= :lo AND pk = :pk", values: withLo(str(flagB)),
			wantErr: errNotSupported,
		},
		{name: "hash must be equality", expr: "pk > :pk", values: partition, wantErr: errNotSupported},
		{name: "range alone", expr: "sk = :pk", values: partition, wantErr: errMissedKey},
		{
			name: "the range of another key", expr: "pk = :pk AND upd = :lo", values: withLo(str(flagA)),
			wantErr: errMissedKey,
		},
		{
			name: "unused value", expr: condPK,
			values:  map[string]types.AttributeValue{valPK: str("v1#a"), ":x": str("x")},
			wantErr: errUnusedPrefix + "{:x}",
		},
		{
			name: "unused name", expr: condPK, names: map[string]string{"#x": "pk"}, values: partition,
			wantErr: errUnusedPrefix + "{#x}",
		},
		{name: "undefined value", expr: "pk = :nope", values: partition, wantErr: "attribute value: :nope"},
		{name: "undefined name", expr: "#n = :pk", values: partition, wantErr: "attribute name: #n"},
		{
			name: "begins_with of a number", expr: "pk = :pk AND begins_with(sk, :lo)", values: withLo(num("1")),
			wantErr: errTypeMismatch,
		},
		{
			name: "begins_with on a number key", index: changed, expr: "pk = :pk AND begins_with(upd, :lo)",
			values: withLo(str("1")), wantErr: "begins_with, operand type: N",
		},
		{
			name:    "a number for a string key",
			expr:    "pk = :pk",
			values:  map[string]types.AttributeValue{valPK: num("1")},
			wantErr: errTypeMismatch,
		},
		{
			name: "a string for a number key", index: changed, expr: "pk = :pk AND upd > :lo", values: withLo(str("1")),
			wantErr: errTypeMismatch,
		},
		{
			name: "a bool value", expr: condPK,
			values:  map[string]types.AttributeValue{valPK: &types.AttributeValueMemberBOOL{Value: true}},
			wantErr: errTypeMismatch,
		},
		{
			name: "limit zero", expr: condPK, values: partition, limit: aws.Int32(0),
			wantErr: "Limit must be greater than or equal to 1",
		},
		{
			name: "start of another partition", expr: condPK, values: partition,
			start:   map[string]types.AttributeValue{"pk": str("v1#z"), "sk": str(flagA)},
			wantErr: errBadStart,
		},
		{
			name: "start of the wrong type", expr: condPK, values: partition,
			start:   map[string]types.AttributeValue{"pk": str("v1#a"), "sk": num("1")},
			wantErr: errBadStart,
		},
		{
			name: "start with a key too many on the table", expr: condPK, values: partition,
			start:   map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagA), attrUpd: num("1")},
			wantErr: errBadStart,
		},
		{
			name: "start of an index without the table keys", index: changed, expr: condPK, values: partition,
			start:   map[string]types.AttributeValue{"pk": str("v1#a"), attrUpd: num("100")},
			wantErr: errBadStart,
		},
		{
			name: "start of an index with three keys", index: changed, expr: condPK, values: partition,
			start:    map[string]types.AttributeValue{"pk": str("v1#a"), "sk": str(flagC), attrUpd: num("100")},
			wantKeys: []string{flagA},
		},
		{name: "select refused", expr: condPK, values: partition, wantErr: errNotSupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, client := seeded(t)

			query := &dynamodb.QueryInput{
				TableName: aws.String(flagsTable), KeyConditionExpression: aws.String(tt.expr),
				ExpressionAttributeValues: tt.values, ExpressionAttributeNames: tt.names,
				ExclusiveStartKey: tt.start, ConsistentRead: aws.Bool(tt.consistent), Limit: tt.limit,
			}
			if tt.index != "" {
				query.IndexName = aws.String(tt.index)
			}

			if tt.name == "select refused" {
				query.Select = types.SelectCount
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
			assert.Equal(t, int32(len(out.Items)), out.Count)
			assert.Equal(t, out.Count, out.ScannedCount)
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

	for name, mutate := range map[string]func(*dynamodb.QueryInput){
		"filter":     func(q *dynamodb.QueryInput) { q.FilterExpression = aws.String("a = :pk") },
		"projection": func(q *dynamodb.QueryInput) { q.ProjectionExpression = aws.String("pk") },
	} {
		refused := *query
		mutate(&refused)

		_, err = client.Query(t.Context(), &refused)
		require.ErrorContains(t, err, errNotSupported, name)
	}

	query.IndexName = aws.String(changed)
	_, err = client.Query(t.Context(), query)
	require.NoError(t, err)

	reqs := srv.Requests()
	assert.Equal(t, changed, reqs[len(reqs)-1].Index, "a test asserts that a read went to the index")
}

// pager reads every page of a query and returns the sort keys of each page and whether the last page named a key.
func pager(t *testing.T, client *dynamodb.Client, query *dynamodb.QueryInput) ([][]string, bool) {
	t.Helper()

	var pages [][]string

	for {
		out, err := client.Query(t.Context(), query)
		require.NoError(t, err)

		pages = append(pages, append([]string{}, sortKeys(out.Items)...))

		if len(out.LastEvaluatedKey) == 0 {
			return pages, false
		}

		if len(pages) > 20 {
			return pages, true
		}

		query.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

func queryOf(index string) *dynamodb.QueryInput {
	query := &dynamodb.QueryInput{
		TableName: aws.String(flagsTable), KeyConditionExpression: aws.String(condPK),
		ExpressionAttributeValues: map[string]types.AttributeValue{valPK: str("v1#a")},
	}
	if index != "" {
		query.IndexName = aws.String(index)
	}

	return query
}

func TestServer_Query_Pages(t *testing.T) {
	t.Parallel()

	tests := []struct {
		limit     *int32
		name      string
		wantPages [][]string
		pageItems int
		items     int
	}{
		{
			name: "the page cap", pageItems: 2, items: 5,
			wantPages: [][]string{{flagN + "0", flagN + "1"}, {flagN + "2", flagN + "3"}, {flagN + "4"}},
		},
		{
			name: "exactly the page cap ends the read", pageItems: 3, items: 3,
			wantPages: [][]string{{flagN + "0", flagN + "1", flagN + "2"}},
		},
		{
			name: "a limit that meets the end leaves an empty last page", items: 3, limit: aws.Int32(3),
			wantPages: [][]string{{flagN + "0", flagN + "1", flagN + "2"}, {}},
		},
		{
			name: "a limit below the end", items: 3, limit: aws.Int32(2),
			wantPages: [][]string{{flagN + "0", flagN + "1"}, {flagN + "2"}},
		},
		{name: "a hundred and one items are one page", items: 101},
	}

	for _, tt := range tests {
		for _, index := range []string{"", changed} {
			t.Run(tt.name+" index="+index, func(t *testing.T) {
				t.Parallel()

				srv := dynamofake.New(t)
				srv.CreateTable(flagsTable, schema())

				if tt.pageItems > 0 {
					srv.SetPageItems(tt.pageItems)
				}

				for i := range tt.items {
					require.NoError(t, srv.Put(flagsTable, item("v1#a", fmt.Sprintf("flag#%d", i), strconv.Itoa(10+i))))
				}

				query := queryOf(index)
				query.Limit = tt.limit
				pages, endless := pager(t, clientOn(t, srv), query)

				assert.False(t, endless)

				if tt.wantPages == nil {
					assert.Len(t, pages, 1, "the cap is far above a hundred small items")
					assert.Len(t, pages[0], tt.items)

					return
				}

				assert.Equal(t, tt.wantPages, pages)
			})
		}
	}
}

func TestServer_Query_Ties(t *testing.T) {
	t.Parallel()

	for _, backwards := range []bool{false, true} {
		t.Run(fmt.Sprintf("backwards=%v", backwards), func(t *testing.T) {
			t.Parallel()

			srv := dynamofake.New(t)
			srv.CreateTable(flagsTable, schema())

			want := make([]string, 0, 10)

			for i := range 10 {
				key := fmt.Sprintf("flag#%d", i)
				want = append(want, key)

				require.NoError(t, srv.Put(flagsTable, item("v1#a", key, "500")))
			}

			if backwards {
				slices.Reverse(want)
			}

			query := queryOf(changed)
			query.Limit = aws.Int32(3)

			if backwards {
				query.ScanIndexForward = aws.Bool(false)
			}

			pages, endless := pager(t, clientOn(t, srv), query)

			assert.False(t, endless, "the last page names no key")

			var got []string
			for _, page := range pages {
				got = append(got, page...)
			}

			assert.Equal(t, want, got, "no item is skipped or repeated across pages of equal times")
		})
	}
}

func TestServer_IndexLag(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.CreateTable(flagsTable, schema())
	client := clientOn(t, srv)

	read := func(index string) []string {
		query := queryOf(index)
		if index == "" {
			query.ConsistentRead = aws.Bool(true)
		}

		out, err := client.Query(t.Context(), query)
		require.NoError(t, err)

		return sortKeys(out.Items)
	}
	indexed := func() []string { return read(changed) }
	based := func() []string { return read("") }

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
		{
			name: "found and missing keys", keys: []map[string]types.AttributeValue{keyOf(flagA), keyOf("gone")},
			wantFound: []string{flagA}, wantReqKeys: 2,
		},
		{name: "the items do not come back in the order of the keys", keys: []map[string]types.AttributeValue{
			keyOf(flagA), keyOf(flagB), keyOf(flagC),
		}, wantFound: []string{flagC, flagB, flagA}, wantReqKeys: 3},
		{name: "a hundred keys", keys: many(100), wantReqKeys: 100},
		{name: "a hundred and one", keys: many(101), wantErr: "Too many items requested"},
		{
			name: "duplicates", keys: []map[string]types.AttributeValue{keyOf("x"), keyOf("x")},
			wantErr: "contains duplicates",
		},
		{
			name: "a key off the schema", keys: []map[string]types.AttributeValue{{"pk": str("v1#a")}},
			wantErr: "does not match the schema",
		},
		{name: "no table", keys: many(1), table: "nope", wantErr: codeNotFound},
		{
			name: "the last keys come back", keys: []map[string]types.AttributeValue{
				keyOf(flagA), keyOf(flagB), keyOf(flagC),
			}, leaveKeys: 2, leaveCalls: 1, wantFound: []string{flagA}, wantLeft: []string{flagB, flagC},
			wantReqKeys: 3,
		},
		{
			name: "leave more than asked", keys: []map[string]types.AttributeValue{keyOf(flagA)},
			leaveKeys: 5, leaveCalls: 1, wantLeft: []string{flagA}, wantReqKeys: 1,
		},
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

			if len(tt.wantLeft) > 0 {
				assert.True(t, aws.ToBool(out.UnprocessedKeys[flagsTable].ConsistentRead),
					"the unprocessed keys keep the consistency of the request")
			}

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
	date := func() string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL(), http.NoBody)
		require.NoError(t, err)

		req.Header.Set("X-Amz-Target", scanTarget)

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)

		defer func() { _ = resp.Body.Close() }()

		return resp.Header.Get("Date")
	}

	assert.Equal(t, "Thu, 01 Jan 2026 00:00:00 GMT", date(), "the start, on an error answer")

	srv.SetDate(time.Date(2027, time.March, 4, 5, 6, 7, 0, time.UTC))
	assert.Equal(t, "Thu, 04 Mar 2027 05:06:07 GMT", date())
}

func TestServer_Seeding(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)

	require.ErrorContains(t, srv.Put("nope", item("a", "b", "")), "no such keyed table")
	require.ErrorContains(t, srv.Delete("nope", `{}`), "no such keyed table")

	srv.CreateTable(flagsTable, schema())

	for _, bad := range []string{
		`{`, `{"pk":{"S":"a"}}`, `{"pk":{"BOOL":true},"sk":{"S":"b"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"BOOL":true}}`, `{"pk":{"S":"a"},"sk":{"N":"1"}}`,
		`{"pk":{"N":"1"},"sk":{"S":"b"}}`, `{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"S":"1"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"1/2"}}`, `{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"0x10"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"` + strings.Repeat("1", 39) + `"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"1e126"}}`, `{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"-1e126"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"1e-131"}}`,
	} {
		require.ErrorContains(t, srv.Put(flagsTable, bad), "key schema", bad)
	}

	for _, good := range []string{
		`{"pk":{"S":"a"},"sk":{"S":"b"},"upd":{"N":"` + strings.Repeat("1", 38) + `"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"c"},"upd":{"N":"1.70E+12"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"d"},"upd":{"N":"` + strings.Repeat("1", 38) + `000000"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"e"},"upd":{"N":"-0.5"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"f"},"upd":{"N":"9.9999999999999999999999999999999999999E+125"}}`,
		`{"pk":{"S":"a"},"sk":{"S":"g"},"upd":{"N":"1E-130"}}`, `{"pk":{"S":"a"},"sk":{"S":"h"},"upd":{"N":"0"}}`,
	} {
		require.NoError(t, srv.Put(flagsTable, good), good)
	}

	require.ErrorContains(t, srv.Delete(flagsTable, `{`), "key schema")
	require.ErrorContains(t, srv.Delete(flagsTable, `{"pk":{"S":"a"}}`), "key schema")
	require.NoError(t, srv.Delete(flagsTable, `{"pk":{"S":"a"},"sk":{"S":"never"}}`), "an absent item is no error")
	require.NoError(t, srv.Delete(flagsTable, `{"pk":{"S":"a"},"sk":{"S":"b"}}`))
	require.NoError(t, srv.Delete(flagsTable, `{"pk":{"S":"a"},"sk":{"S":"b"}}`), "the second delete finds nothing")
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

func TestServer_BatchGetItem_NoKeys(t *testing.T) {
	t.Parallel()

	srv, _ := seeded(t)
	status, body := call(t, srv, "DynamoDB_20120810.BatchGetItem", signed(),
		`{"RequestItems":{"flags":{"Keys":[]}}}`)

	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, body, "Member must have length greater than or equal to 1")
}

func TestServer_BatchGetItem_EmptyRequest(t *testing.T) {
	t.Parallel()

	srv, client := seeded(t)
	srv.LeaveUnprocessed(1, 1)

	status, body := call(t, srv, "DynamoDB_20120810.BatchGetItem", signed(), `{"RequestItems":{}}`)
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, body, "ValidationException")

	out, err := client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			flagsTable: {Keys: []map[string]types.AttributeValue{keyOf(flagA), keyOf(flagC)}},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{flagC}, sortKeys(unprocessed(out)), "the refused request left the scripted call pending")
}

func TestServer_DeleteTable_Keyed(t *testing.T) {
	t.Parallel()

	srv, client := seeded(t)
	srv.DeleteTable(flagsTable)

	_, err := client.Query(t.Context(), queryOf(""))
	require.ErrorContains(t, err, codeNotFound)

	_, err = client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			flagsTable: {Keys: []map[string]types.AttributeValue{keyOf(flagA)}},
		},
	})
	require.ErrorContains(t, err, codeNotFound)
	require.ErrorContains(t, srv.Put(flagsTable, item("v1#a", flagA, "1")), "no such keyed table")
}

func TestServer_Keys_DoNotRunTogether(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.CreateTable(flagsTable, schema())

	require.NoError(t, srv.Put(flagsTable, `{"pk":{"S":"a"},"sk":{"S":"b\u0000Sc"}}`))
	require.NoError(t, srv.Put(flagsTable, `{"pk":{"S":"a\u0000Sb"},"sk":{"S":"c"}}`))

	out, err := clientOn(t, srv).Scan(t.Context(), &dynamodb.ScanInput{TableName: aws.String(flagsTable)})
	require.NoError(t, err)
	assert.Len(t, out.Items, 2, "two different keys are two items")
}

func TestServer_CreateTable_OwnsItsIndexes(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	shared := schema()
	srv.CreateTable(flagsTable, shared)

	shared.Indexes[0].Name = "renamed"
	srv.CreateTable("other", shared)

	_, err := clientOn(t, srv).Query(t.Context(), queryOf(changed))
	require.NoError(t, err, "the first table keeps the name its index had")
}

// drain reads every page, feeding each LastEvaluatedKey back, and counts how often each table partition key came up.
func drain(t *testing.T, client *dynamodb.Client, query *dynamodb.QueryInput) map[string]int {
	t.Helper()

	seen := map[string]int{}

	for page := 0; ; page++ {
		require.Less(t, page, 20, "the pages end")

		out, err := client.Query(t.Context(), query)
		require.NoError(t, err, "the key the fake returned is a key it accepts")

		for _, it := range out.Items {
			if text, ok := it["pk"].(*types.AttributeValueMemberS); ok {
				seen[text.Value]++
			}
		}

		if len(out.LastEvaluatedKey) == 0 {
			return seen
		}

		query.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// TestServer_Query_ResumesFromItsOwnKey feeds the LastEvaluatedKey of every page back as ExclusiveStartKey for the
// index shapes the adapter can use: the partition key of the table, another one, and number keys.
func TestServer_Query_ResumesFromItsOwnKey(t *testing.T) {
	t.Parallel()

	byGroup := dynamofake.Index{
		Name: "bygroup", HashKey: "grp", HashType: dynamofake.TypeS, RangeKey: "sk",
		RangeType: dynamofake.TypeS,
	}
	byTime := dynamofake.Index{
		Name: "bytime", HashKey: "tgrp", HashType: dynamofake.TypeN, RangeKey: attrUpd,
		RangeType: dynamofake.TypeN,
	}
	items := []string{
		`{"pk":{"S":"x1"},"sk":{"S":"s1"},"grp":{"S":"g"},"upd":{"N":"2.0"}}`,
		`{"pk":{"S":"x2"},"sk":{"S":"s1"},"grp":{"S":"g"},"upd":{"N":"2"}}`,
		`{"pk":{"S":"x3"},"sk":{"S":"s2"},"grp":{"S":"g"},"upd":{"N":"1.50"}}`,
		`{"pk":{"S":"x4"},"sk":{"S":"s3"},"grp":{"S":"g"},"upd":{"N":"1.5"}}`,
		`{"pk":{"S":"x5"},"sk":{"S":"s4"},"tgrp":{"N":"7.0"},"upd":{"N":"2"}}`,
		`{"pk":{"S":"x6"},"sk":{"S":"s5"},"tgrp":{"N":"7"},"upd":{"N":"2.00"}}`,
		`{"pk":{"S":"x7"},"sk":{"S":"s6"},"tgrp":{"N":"7"},"upd":{"N":"3"}}`,
	}
	tests := []struct {
		partition types.AttributeValue
		name      string
		index     string
		hashAttr  string
		wantCount int
	}{
		{
			name: "an index with another partition key", index: "bygroup", hashAttr: "grp", partition: str("g"),
			wantCount: 4,
		},
		{
			name: "a number partition and a number range with ties", index: "bytime", hashAttr: "tgrp",
			partition: num("7.0"), wantCount: 3,
		},
	}

	for _, tt := range tests {
		for _, limit := range []int32{1, 2} {
			for _, forward := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s limit=%d forward=%v", tt.name, limit, forward), func(t *testing.T) {
					t.Parallel()

					srv := dynamofake.New(t)
					srv.CreateTable(flagsTable, &dynamofake.Schema{
						HashKey: "pk", HashType: dynamofake.TypeS, RangeKey: "sk", RangeType: dynamofake.TypeS,
						Indexes: []dynamofake.Index{byGroup, byTime},
					})

					for _, it := range items {
						require.NoError(t, srv.Put(flagsTable, it))
					}

					query := &dynamodb.QueryInput{
						TableName: aws.String(flagsTable), IndexName: aws.String(tt.index),
						KeyConditionExpression:    aws.String(tt.hashAttr + " = :g"),
						ExpressionAttributeValues: map[string]types.AttributeValue{":g": tt.partition},
						Limit:                     aws.Int32(limit), ScanIndexForward: aws.Bool(forward),
					}
					seen := drain(t, clientOn(t, srv), query)

					assert.Len(t, seen, tt.wantCount)

					for key, count := range seen {
						assert.Equal(t, 1, count, "%s is read once", key)
					}
				})
			}
		}
	}
}
