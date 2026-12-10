package dynamosegment_test

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

const testTable = "semaphore_flags"

// attrs is the attributes of an item of the fake table.
type attrs = map[string]types.AttributeValue

// fakeClient is a deterministic fake of the two calls that the provider makes: an in-memory table, with the limits of
// the service that matter (100 keys for a BatchGetItem, a page size for Query) and faults a test arranges.
type fakeClient struct {
	failBatch   error
	table       map[[2]string]attrs
	leave       []int
	batches     []int
	failQueryAt int
	queries     int
	mu          sync.Mutex
	sawTooBig   atomic.Bool
}

func newFake() *fakeClient { return &fakeClient{table: map[[2]string]attrs{}} }

// text is the string of a string attribute value, empty for any other.
func text(val types.AttributeValue) string {
	if str, ok := val.(*types.AttributeValueMemberS); ok {
		return str.Value
	}

	return ""
}

func num(n int) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.Itoa(n)}
}

func (f *fakeClient) BatchGetItem(
	_ context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	req := in.RequestItems[testTable]
	f.batches = append(f.batches, len(req.Keys))

	if f.failBatch != nil {
		return nil, f.failBatch
	}

	if len(req.Keys) > dynamoproto.MaxBatchKeys {
		f.sawTooBig.Store(true)

		return nil, &smithy.GenericAPIError{Code: "ValidationException"}
	}

	leave := 0
	if call := len(f.batches) - 1; call < len(f.leave) {
		leave = f.leave[call]
	}

	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{testTable: {}}}
	unprocessed := dynamodb.BatchGetItemOutput{UnprocessedKeys: map[string]types.KeysAndAttributes{}}

	for i, key := range req.Keys {
		if i >= len(req.Keys)-leave {
			kept := unprocessed.UnprocessedKeys[testTable]
			kept.Keys = append(kept.Keys, key)
			unprocessed.UnprocessedKeys[testTable] = kept

			continue
		}

		if item, ok := f.table[[2]string{text(key[dynamoproto.AttrPK]), text(key[dynamoproto.AttrSK])}]; ok {
			out.Responses[testTable] = append(out.Responses[testTable], item)
		}
	}

	out.UnprocessedKeys = unprocessed.UnprocessedKeys

	return out, nil
}

func (f *fakeClient) Query(
	_ context.Context, input *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.queries++
	if f.queries == f.failQueryAt {
		return nil, &smithy.GenericAPIError{Code: "ProvisionedThroughputExceededException"}
	}

	partition := text(input.ExpressionAttributeValues[":pk"])
	sortKey := text(input.ExpressionAttributeValues[":sk"])

	out := &dynamodb.QueryOutput{}
	if item, ok := f.table[[2]string{partition, sortKey}]; ok {
		out.Items = append(out.Items, item)
		out.Count = 1
	}

	return out, nil
}

var errBoom = errors.New("connection refused: endpoint https://dynamodb.example:443")

func (f *fakeClient) put(partition, sortKey string, more attrs) {
	f.mu.Lock()
	defer f.mu.Unlock()

	item := attrs{
		dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: partition},
		dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: sortKey},
	}
	maps.Copy(item, more)

	f.table[[2]string{partition, sortKey}] = item
}

// member writes a member item of the keys layout: the id is in the partition key.
func (f *fakeClient) member(segmentName, id string) {
	f.put(dynamoproto.MetaPK(segmentName)+"#"+id, dynamoproto.SKMember, nil)
}

// set writes the item of the set layout.
func (f *fakeClient) set(segmentName string, ids ...string) {
	f.put(dynamoproto.MetaPK(segmentName), dynamoproto.SKSet,
		attrs{dynamoproto.AttrIDs: &types.AttributeValueMemberSS{Value: ids}})
}

// meta writes the metadata item of a segment.
func (f *fakeClient) meta(segmentName string, more attrs) {
	f.put(dynamoproto.MetaPK(segmentName), dynamoproto.SKMeta, more)
}
