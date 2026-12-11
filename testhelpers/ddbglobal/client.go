package ddbglobal

import (
	"context"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
)

// Stats is what the calls of one region cost, as the service would count it.
type Stats struct {
	// Writes is the number of UpdateItem calls that were applied; Refused those whose condition failed.
	Writes, Refused int
	// WriteUnits is the write capacity units of the applied writes: 1 for each 1 KB of the item, rounded up.
	WriteUnits int
	// Queries is the number of Query calls, which is the number of pages read, and Batches the BatchGetItem calls.
	Queries, Batches int
	// Items is the number of items evaluated by the reads, and Bytes their size.
	Items, Bytes int
	// ReadUnits is the read capacity units: 1 for each 4 KB of a page of a strongly consistent read, half of it for an
	// eventually consistent one.
	ReadUnits float64
}

// Stats is the cost counters of a region.
func (t *Table) Stats(region string) Stats {
	t.mu.Lock()
	defer t.mu.Unlock()

	return *t.stats[region]
}

// Client answers the calls of the usage exporter and reader against one replica.
type Client struct {
	table *Table
	route func() string
}

func apiError(code string) error { return &smithy.GenericAPIError{Code: code, Message: "ddbglobal"} }

func sizeOf(attrs Item) int {
	size := 0
	for name, value := range attrs {
		size += len(name) + len(text(value))
	}

	return size
}

// UpdateItem applies the update on the replica, checking the condition against what that replica holds.
func (c *Client) UpdateItem(
	_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	region := c.route()
	key := itemKey{pk: text(in.Key["pk"]), sk: text(in.Key["sk"])}
	have := t.replicas[region][key].attrs
	sc := scope{names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues}

	if in.ConditionExpression != nil {
		ok, err := sc.holds(*in.ConditionExpression, have)
		if err != nil {
			return nil, apiError("ValidationException")
		}

		if !ok {
			t.stats[region].Refused++

			refused := &types.ConditionalCheckFailedException{Message: aws.String("ddbglobal")}
			if in.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld && have != nil {
				refused.Item = clone(have)
			}

			return nil, refused
		}
	}

	if have == nil {
		have = Item{"pk": in.Key["pk"], "sk": in.Key["sk"]}
	}

	next, err := sc.apply(aws.ToString(in.UpdateExpression), have)
	if err != nil {
		return nil, apiError("ValidationException")
	}

	t.write(region, key, next)
	t.stats[region].Writes++
	t.stats[region].WriteUnits += max(1, int(math.Ceil(float64(sizeOf(next))/1024)))

	return &dynamodb.UpdateItemOutput{}, nil
}

// Query reads one page of the partition on the replica, in sort key order: the key condition is "#pk = :p" with
// "AND #sk BETWEEN :lo AND :hi" or without it, the filter is applied after the page is read.
func (c *Client) Query(
	_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	if in.IndexName != nil {
		return nil, apiError("ValidationException")
	}

	region := c.route()
	rows := c.partition(region, in)
	out := &dynamodb.QueryOutput{}
	read := 0
	evaluated := 0

	for _, held := range rows {
		size := sizeOf(held.attrs)
		if read+size > t.pageBytes && evaluated > 0 {
			break
		}

		read += size
		evaluated++

		if passes(in, held.attrs) {
			out.Items = append(out.Items, clone(held.attrs))
		}
	}

	if evaluated < len(rows) {
		out.LastEvaluatedKey = Item{"pk": strAttr(rows[evaluated-1].key.pk), "sk": strAttr(rows[evaluated-1].key.sk)}
	}

	st := t.stats[region]
	st.Queries++
	st.Items += evaluated
	st.Bytes += read
	st.ReadUnits += units(read, aws.ToBool(in.ConsistentRead))

	return out, nil
}

func units(bytes int, strong bool) float64 {
	u := math.Ceil(float64(bytes) / 4096)
	if !strong {
		u /= 2
	}

	return u
}

func strAttr(s string) types.AttributeValue { return &types.AttributeValueMemberS{Value: s} }

func clone(attrs Item) Item { return maps.Clone(attrs) }

type row struct {
	attrs Item
	key   itemKey
}

// partition is the rows of the key condition after the start key, in sort key order.
func (c *Client) partition(region string, in *dynamodb.QueryInput) []row {
	pk := text(in.ExpressionAttributeValues[":p"])
	low, hasRange := in.ExpressionAttributeValues[":lo"]
	start := ""

	if in.ExclusiveStartKey != nil {
		start = text(in.ExclusiveStartKey["sk"])
	}

	var rows []row

	for key, held := range c.table.replicas[region] {
		if key.pk != pk || (in.ExclusiveStartKey != nil && key.sk <= start) {
			continue
		}

		if hasRange && (key.sk < text(low) || key.sk > text(in.ExpressionAttributeValues[":hi"])) {
			continue
		}

		rows = append(rows, row{key: key, attrs: held.attrs})
	}

	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.key.sk, b.key.sk) })

	return rows
}

// passes is the filter "attribute_not_exists(#exp) OR #exp > :now" of the reader (no filter passes all).
func passes(in *dynamodb.QueryInput, attrs Item) bool {
	if in.FilterExpression == nil {
		return true
	}

	sc := scope{names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues}
	ok, err := sc.holds(*in.FilterExpression, attrs)

	return err == nil && ok
}

// BatchGetItem reads the items of the keys on the replica.
func (c *Client) BatchGetItem(
	_ context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	region := c.route()
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{}}
	st := t.stats[region]
	st.Batches++

	for name, request := range in.RequestItems {
		if len(request.Keys) > 100 {
			return nil, apiError("ValidationException")
		}

		for _, k := range request.Keys {
			held, ok := t.replicas[region][itemKey{pk: text(k["pk"]), sk: text(k["sk"])}]
			if !ok {
				continue
			}

			out.Responses[name] = append(out.Responses[name], clone(held.attrs))
			size := sizeOf(held.attrs)
			st.Items++
			st.Bytes += size
			st.ReadUnits += units(size, aws.ToBool(request.ConsistentRead))
		}
	}

	return out, nil
}
