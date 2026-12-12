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
	// Puts is the number of items written by BatchWriteItem (they count in Writes and WriteUnits too) and BatchWrites the
	// number of those calls.
	Puts, BatchWrites int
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

const (
	// bytesPerWriteUnit is the size of one write capacity unit, bytesPerReadUnit the one of a read capacity unit of a
	// strongly consistent read, and batchGetLimit the keys of one BatchGetItem.
	bytesPerWriteUnit = 1024
	bytesPerReadUnit  = 4096
	batchGetLimit     = 100
)

// validationError is the answer to an expression that the model does not understand.
func validationError() error {
	return &smithy.GenericAPIError{Code: "ValidationException", Message: "ddbglobal"}
}

func sizeOf(attrs Item) int {
	size := 0
	for name, value := range attrs {
		size += len(name) + valueSize(value)
	}

	return size
}

// mapEntryOverhead is the bytes that the model adds for each entry of a map attribute, as the service does.
const mapEntryOverhead = 3

// valueSize is the size of an attribute value: the text of a string or number, and the sum of the names and values of
// the entries of a map.
func valueSize(value types.AttributeValue) int {
	if packed, ok := value.(*types.AttributeValueMemberM); ok {
		size := 0
		for name, entry := range packed.Value {
			size += len(name) + valueSize(entry) + mapEntryOverhead
		}

		return size
	}

	return len(text(value))
}

// UpdateItem applies the update on the replica, checking the condition against what that replica holds.
func (c *Client) UpdateItem(
	_ context.Context, req *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	region := c.route()
	key := itemKey{pk: text(req.Key["pk"]), sk: text(req.Key["sk"])}
	have := t.replicas[region][key].attrs
	expr := scope{names: req.ExpressionAttributeNames, values: req.ExpressionAttributeValues}

	if req.ConditionExpression != nil {
		ok, err := expr.holds(*req.ConditionExpression, have)
		if err != nil {
			return nil, validationError()
		}

		if !ok {
			t.stats[region].Refused++

			refused := &types.ConditionalCheckFailedException{Message: aws.String("ddbglobal")}
			if req.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld &&
				have != nil {
				refused.Item = clone(have)
			}

			return nil, refused
		}
	}

	if have == nil {
		have = Item{"pk": req.Key["pk"], "sk": req.Key["sk"]}
	}

	next, err := expr.apply(aws.ToString(req.UpdateExpression), have)
	if err != nil {
		return nil, validationError()
	}

	t.write(region, key, next)
	t.stats[region].Writes++
	t.stats[region].WriteUnits += max(1, int(math.Ceil(float64(sizeOf(next))/bytesPerWriteUnit)))

	return &dynamodb.UpdateItemOutput{}, nil
}

// Query reads one page of the partition on the replica, in sort key order: the key condition is "#pk = :p" with
// "AND #sk BETWEEN :lo AND :hi" or without it, the filter is applied after the page is read.
func (c *Client) Query(
	_ context.Context, req *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	if req.IndexName != nil {
		return nil, validationError()
	}

	region := c.route()
	rows := c.partition(region, req)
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

		if passes(req, held.attrs) {
			out.Items = append(out.Items, clone(held.attrs))
		}
	}

	if evaluated < len(rows) {
		out.LastEvaluatedKey = Item{"pk": strAttr(rows[evaluated-1].key.pk), "sk": strAttr(rows[evaluated-1].key.sk)}
	}

	stat := t.stats[region]
	stat.Queries++
	stat.Items += evaluated
	stat.Bytes += read
	stat.ReadUnits += units(read, aws.ToBool(req.ConsistentRead))

	return out, nil
}

func units(bytes int, strong bool) float64 {
	u := math.Ceil(float64(bytes) / bytesPerReadUnit)
	if !strong {
		u /= 2
	}

	return u
}

func strAttr(s string) *types.AttributeValueMemberS { return &types.AttributeValueMemberS{Value: s} }

func clone(attrs Item) Item { return maps.Clone(attrs) }

type row struct {
	attrs Item
	key   itemKey
}

// passes is the filter "attribute_not_exists(#exp) OR #exp > :now" of the reader (no filter passes all).
func passes(req *dynamodb.QueryInput, attrs Item) bool {
	if req.FilterExpression == nil {
		return true
	}

	expr := scope{names: req.ExpressionAttributeNames, values: req.ExpressionAttributeValues}
	ok, err := expr.holds(*req.FilterExpression, attrs)

	return err == nil && ok
}

// BatchGetItem reads the items of the keys on the replica.
func (c *Client) BatchGetItem(
	_ context.Context, req *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	region := c.route()
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{}}
	stat := t.stats[region]
	stat.Batches++

	for name, request := range req.RequestItems {
		if len(request.Keys) > batchGetLimit {
			return nil, validationError()
		}

		for _, k := range request.Keys {
			held, ok := t.replicas[region][itemKey{pk: text(k["pk"]), sk: text(k["sk"])}]
			if !ok || held.attrs == nil {
				continue
			}

			out.Responses[name] = append(out.Responses[name], clone(held.attrs))
			size := sizeOf(held.attrs)
			stat.Items++
			stat.Bytes += size
			stat.ReadUnits += units(size, aws.ToBool(request.ConsistentRead))
		}
	}

	return out, nil
}

// batchWriteLimit is the requests of one BatchWriteItem.
const batchWriteLimit = 25

// BatchWriteItem puts the items on the replica, each one whole (a put replaces the item), as the service does: no
// condition, a write unit for each 1 KB of an item. Deletes are not modelled and are refused.
func (c *Client) BatchWriteItem(
	_ context.Context, req *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	t := c.table
	t.mu.Lock()
	defer t.mu.Unlock()

	region := c.route()
	count := 0

	for _, requests := range req.RequestItems {
		count += len(requests)
	}

	if count > batchWriteLimit {
		return nil, validationError()
	}

	stat := t.stats[region]
	stat.BatchWrites++

	for _, requests := range req.RequestItems {
		for _, request := range requests {
			if request.PutRequest == nil {
				return nil, validationError()
			}

			attrs := clone(request.PutRequest.Item)
			t.write(region, itemKey{pk: text(attrs["pk"]), sk: text(attrs["sk"])}, attrs)

			stat.Writes++
			stat.Puts++
			stat.WriteUnits += max(1, int(math.Ceil(float64(sizeOf(attrs))/bytesPerWriteUnit)))
		}
	}

	return &dynamodb.BatchWriteItemOutput{}, nil
}

// partition is the rows of the key condition after the start key, in sort key order.
func (c *Client) partition(region string, req *dynamodb.QueryInput) []row {
	partitionKey := text(req.ExpressionAttributeValues[":p"])
	low, hasRange := req.ExpressionAttributeValues[":lo"]
	start := ""

	if req.ExclusiveStartKey != nil {
		start = text(req.ExclusiveStartKey["sk"])
	}

	var rows []row

	for key, held := range c.table.replicas[region] {
		if held.attrs == nil || key.pk != partitionKey || (req.ExclusiveStartKey != nil && key.sk <= start) {
			continue
		}

		if hasRange && (key.sk < text(low) || key.sk > text(req.ExpressionAttributeValues[":hi"])) {
			continue
		}

		rows = append(rows, row{key: key, attrs: held.attrs})
	}

	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.key.sk, b.key.sk) })

	return rows
}
