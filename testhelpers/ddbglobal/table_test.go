package ddbglobal_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

const (
	east = "east"
	west = "west"
	rows = "rows"
	// invalid is the code of the answer to an expression that the model does not know.
	invalid = "ValidationException"
	setN    = "SET #n = :n"
	setQ    = "SET #q = :n"
)

func start() time.Time { return time.Date(2099, 6, 15, 10, 0, 0, 0, time.UTC) }

func text(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func number(value int) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.Itoa(value)}
}

func setTotal(sortKey string, total int, condition string) *dynamodb.UpdateItemInput {
	input := &dynamodb.UpdateItemInput{
		TableName:                aws.String(rows),
		Key:                      map[string]types.AttributeValue{"pk": text("p"), "sk": text(sortKey)},
		UpdateExpression:         aws.String(setN),
		ExpressionAttributeNames: map[string]string{"#n": "n"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":n": number(total),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	}

	if condition != "" {
		input.ConditionExpression = aws.String(condition)
	}

	return input
}

func TestTable_Replication(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// wait is how far the clock moves before the second region is read
		wait    time.Duration
		settle  bool
		want    int
		wantPen int
	}{
		{name: "before the lag", wait: time.Second, want: 0, wantPen: 1},
		{name: "after the lag", wait: 10 * time.Second, want: 1, wantPen: 0},
		{name: "settled early", wait: time.Second, settle: true, want: 1, wantPen: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			table := ddbglobal.New(start(), east, west)
			table.SetLag(5 * time.Second)

			_, err := table.Region(east).UpdateItem(t.Context(), setTotal("a", 1, ""))
			require.NoError(t, err)

			table.Advance(tt.wait)

			if tt.settle {
				table.Settle()
			}

			assert.Len(t, table.Items(west), tt.want)
			assert.Equal(t, tt.wantPen, table.Pending())
			assert.Equal(t, start().Add(tt.wait), table.Now())
		})
	}
}

func TestClient_UpdateItem(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		condition string
		wantErr   string
		wantItem  string
		total     int
		wantRefd  int
	}{
		{name: "no condition", total: 5, wantItem: "5"},
		{name: "a larger total", condition: "attribute_not_exists(#n) OR #n <= :n", total: 9, wantItem: "9"},
		{name: "a smaller total is refused", condition: "attribute_not_exists(#n) OR #n <= :n", total: 2,
			wantErr: "ConditionalCheckFailedException", wantItem: "5", wantRefd: 1},
		{name: "a group", condition: "#n = :n OR (#n <= :n AND #n >= :n)", total: 5, wantItem: "5"},
		{name: "a group of one", condition: "(#n = :n)", total: 5, wantItem: "5"},
		{name: "an expression the model does not know", condition: "size(#n) > :n", total: 5,
			wantErr: invalid, wantItem: "5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			table := ddbglobal.New(start(), east)
			client := table.Region(east)

			_, err := client.UpdateItem(t.Context(), setTotal("a", 5, ""))
			require.NoError(t, err)

			_, err = client.UpdateItem(t.Context(), setTotal("a", tt.total, tt.condition))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			items := table.Items(east)
			require.Len(t, items, 1)
			held, isNumber := items[0]["n"].(*types.AttributeValueMemberN)
			require.True(t, isNumber)
			assert.Equal(t, tt.wantItem, held.Value)
			assert.Equal(t, tt.wantRefd, table.Stats(east).Refused)
		})
	}
}

func TestClient_Reads(t *testing.T) {
	t.Parallel()

	table := ddbglobal.New(start(), east)
	table.SetPageBytes(20)
	client := table.Routed(func() string { return east })

	for i := range 6 {
		_, err := client.UpdateItem(t.Context(), setTotal("k"+strconv.Itoa(i), i, ""))
		require.NoError(t, err)
	}

	query := &dynamodb.QueryInput{
		TableName:                aws.String(rows),
		KeyConditionExpression:   aws.String("#pk = :p"),
		ExpressionAttributeNames: map[string]string{"#pk": "pk"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":p": text("p"), ":lo": text("k1"), ":hi": text("k4"),
		},
		ConsistentRead: aws.Bool(true),
	}

	var (
		got   int
		pages int
	)

	for {
		out, err := client.Query(t.Context(), query)
		require.NoError(t, err)

		got += len(out.Items)
		pages++

		if out.LastEvaluatedKey == nil {
			break
		}

		query.ExclusiveStartKey = out.LastEvaluatedKey
	}

	assert.Equal(t, 4, got, "k1 to k4")
	assert.Greater(t, pages, 1, "small pages")

	stats := table.Stats(east)
	assert.Equal(t, pages, stats.Queries)
	assert.Equal(t, 6, stats.Writes)
	assert.Positive(t, stats.ReadUnits)

	batch, err := client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{rows: {Keys: []map[string]types.AttributeValue{
			{"pk": text("p"), "sk": text("k0")}, {"pk": text("p"), "sk": text("missing")},
		}}},
	})
	require.NoError(t, err)
	assert.Len(t, batch.Responses[rows], 1)
	assert.Equal(t, 1, table.Stats(east).Batches)

	_, err = client.Query(t.Context(), &dynamodb.QueryInput{IndexName: aws.String("idx")})
	require.ErrorContains(t, err, invalid)
}

func TestClient_Expressions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		update    string
		condition string
		names     map[string]string
		wantErr   string
		wantN     string
		wantX     bool
	}{
		{name: "add", update: "ADD #n :n", wantN: "8", wantX: true},
		{name: "remove", update: "SET #n = :n REMOVE #x", wantN: "3"},
		{name: "set and add", update: "SET #x = :n ADD #n :n", wantN: "8", wantX: true},
		{
			name:      "less",
			update:    setN,
			condition: "#n < :n",
			wantErr:   "ConditionalCheckFailed",
			wantN:     "5",
			wantX:     true,
		},
		{name: "greater", update: setN, condition: "#n > :n", wantN: "3", wantX: true},
		{name: "at least", update: setN, condition: "#n >= :n", wantN: "3", wantX: true},
		{
			name:    "a name that is not defined",
			update:  setQ,
			wantErr: invalid,
			wantN:   "5",
			wantX:   true,
		},
		{
			name:    "a clause that is not known",
			update:  "SET #n + :n",
			wantErr: invalid,
			wantN:   "5",
			wantX:   true,
		},
		{name: "a text added", update: "ADD #x :t", wantErr: invalid, wantN: "5", wantX: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			table := ddbglobal.New(start(), east)
			client := table.Region(east)

			seed := setTotal("a", 5, "")
			seed.UpdateExpression = aws.String("SET #n = :n, #x = :n")
			seed.ExpressionAttributeNames = map[string]string{"#n": "n", "#x": "x"}
			_, err := client.UpdateItem(t.Context(), seed)
			require.NoError(t, err)

			input := setTotal("a", 3, tt.condition)
			input.UpdateExpression = aws.String(tt.update)
			input.ExpressionAttributeNames = map[string]string{"#n": "n", "#x": "x"}
			input.ExpressionAttributeValues[":t"] = text("words")

			if tt.condition == "" && tt.update != setQ {
				input.ConditionExpression = nil
			}

			if tt.update == setQ {
				input.ExpressionAttributeNames = map[string]string{"#n": "n"}
			}

			_, err = client.UpdateItem(t.Context(), input)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			items := table.Items(east)
			require.Len(t, items, 1)

			held, isNumber := items[0]["n"].(*types.AttributeValueMemberN)
			require.True(t, isNumber)
			assert.Equal(t, tt.wantN, held.Value)

			_, hasX := items[0]["x"]
			assert.Equal(t, tt.wantX, hasX)
		})
	}
}

func TestClient_ReadLimits(t *testing.T) {
	t.Parallel()

	table := ddbglobal.New(start(), east)
	client := table.Region(east)

	for _, expiry := range []int{1, 100} {
		input := setTotal("e"+strconv.Itoa(expiry), 1, "")
		input.UpdateExpression = aws.String("SET #n = :n, #exp = :e")
		input.ExpressionAttributeNames = map[string]string{"#n": "n", "#exp": "exp"}
		input.ExpressionAttributeValues[":e"] = number(expiry)
		_, err := client.UpdateItem(t.Context(), input)
		require.NoError(t, err)
	}

	out, err := client.Query(t.Context(), &dynamodb.QueryInput{
		KeyConditionExpression:   aws.String("#pk = :p"),
		FilterExpression:         aws.String("attribute_not_exists(#exp) OR #exp > :now"),
		ExpressionAttributeNames: map[string]string{"#pk": "pk", "#exp": "exp"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":p": text("p"), ":now": number(50),
		},
	})
	require.NoError(t, err)
	assert.Len(t, out.Items, 1, "the filter drops the expired")

	keys := make([]map[string]types.AttributeValue, 101)
	for i := range keys {
		keys[i] = map[string]types.AttributeValue{"pk": text("p"), "sk": text(strconv.Itoa(i))}
	}

	_, err = client.BatchGetItem(t.Context(), &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{rows: {Keys: keys}},
	})
	require.ErrorContains(t, err, invalid)

	_, err = client.UpdateItem(t.Context(), setTotal("z", 1, "attribute_not_exists(#n) OR #n <= :undefined"))
	require.NoError(t, err, "the first write finds no item and never reads the value")
}

// A delete replicates like a write: the other region drops the item when it arrives, and a later write of a region
// that has not seen it brings the item back.
func TestTable_Delete(t *testing.T) {
	t.Parallel()

	table := ddbglobal.New(start(), east, west)
	table.SetLag(5 * time.Second)

	_, err := table.Region(east).UpdateItem(t.Context(), setTotal("a", 1, ""))
	require.NoError(t, err)
	table.Settle()
	require.Len(t, table.Items(west), 1)

	assert.True(t, table.Delete(east, "p", "a"))
	assert.False(t, table.Delete(east, "p", "missing"))
	assert.Empty(t, table.Items(east))
	assert.Len(t, table.Items(west), 1, "the delete has not arrived")

	table.Advance(10 * time.Second)
	assert.Empty(t, table.Items(west), "the delete arrived")

	// a write that the other region made after the delete wins on every replica
	_, err = table.Region(west).UpdateItem(t.Context(), setTotal("a", 4, ""))
	require.NoError(t, err)
	table.Advance(10 * time.Second)
	assert.Len(t, table.Items(east), 1)
}

// With skew the replica whose clock is behind loses a conflict that it won in time.
func TestTable_Skew(t *testing.T) {
	t.Parallel()

	table := ddbglobal.New(start(), east, west)
	table.SetLag(5 * time.Second)
	table.SetSkew(east, 10*time.Second)

	_, err := table.Region(east).UpdateItem(t.Context(), setTotal("a", 5, ""))
	require.NoError(t, err)
	table.Advance(2 * time.Second)

	_, err = table.Region(west).UpdateItem(t.Context(), setTotal("a", 3, ""))
	require.NoError(t, err)
	table.Advance(10 * time.Second)

	for _, region := range []string{east, west} {
		items := table.Items(region)
		require.Len(t, items, 1, region)

		held, ok := items[0]["n"].(*types.AttributeValueMemberN)
		require.True(t, ok)
		assert.Equal(t, "5", held.Value, region+": the later write in time lost")
	}
}

// A map attribute is billed by the sizes of its entries (name, value and a few bytes each), so that many small counters
// in one item cost by the item and not by the counter.
func TestClient_UpdateItem_MapWriteUnits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		entries   int
		wantUnits int
	}{
		{name: "few entries fit one unit", entries: 5, wantUnits: 1},
		{name: "a hundred entries of 30 bytes", entries: 100, wantUnits: 3},
		{name: "a thousand entries", entries: 1000, wantUnits: 28},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entries := make(map[string]types.AttributeValue, tt.entries)
			for i := range tt.entries {
				entries[fmt.Sprintf("flag-%019d", i)] = number(1)
			}

			table := ddbglobal.New(start(), east)
			_, err := table.Region(east).UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
				TableName:                aws.String(rows),
				Key:                      map[string]types.AttributeValue{"pk": text("p"), "sk": text("w")},
				UpdateExpression:         aws.String("SET #c = :c"),
				ExpressionAttributeNames: map[string]string{"#c": "c"},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":c": &types.AttributeValueMemberM{Value: entries},
				},
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantUnits, table.Stats(east).WriteUnits)
		})
	}
}
