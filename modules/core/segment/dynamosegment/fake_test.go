package dynamosegment_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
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
	table map[[2]string]attrs
	// failBatch, when set, is returned by every BatchGetItem.
	failBatch error
	// failQueryAt is the number of the Query call (from 1) that fails; 0 for none.
	failQueryAt int
	// leave is how many keys of the first BatchGetItem calls the fake leaves unprocessed: one number for each call.
	leave []int
	// pageSize is the number of items of a page of Query; 0 means all.
	pageSize int
	// batches records the number of keys of each BatchGetItem.
	batches []int
	// sawTooBig is set when a BatchGetItem got more than 100 keys, which the service refuses.
	sawTooBig atomic.Bool
	queries   int
	mu        sync.Mutex
}

func newFake() *fakeClient { return &fakeClient{table: map[[2]string]attrs{}} }

func (f *fakeClient) put(pk, sk string, more attrs) {
	f.mu.Lock()
	defer f.mu.Unlock()

	item := attrs{
		dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: pk},
		dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: sk},
	}
	for name, val := range more {
		item[name] = val
	}

	f.table[[2]string{pk, sk}] = item
}

// member writes a member item of the keys layout.
func (f *fakeClient) member(segmentName string, gen int64, id string) {
	f.put(dynamoproto.MemberPK(segmentName, gen), dynamoproto.SKMemberPrefix+id, nil)
}

// set writes the item of the set layout.
func (f *fakeClient) set(segmentName string, gen int64, ids ...string) {
	f.put(dynamoproto.MemberPK(segmentName, gen), dynamoproto.SKSet,
		attrs{dynamoproto.AttrIDs: &types.AttributeValueMemberSS{Value: ids}})
}

// meta writes the metadata item of a segment.
func (f *fakeClient) meta(segmentName string, more attrs) {
	f.put(dynamoproto.MetaPK(segmentName), dynamoproto.SKMeta, more)
}

func num(n int) types.AttributeValue { return &types.AttributeValueMemberN{Value: strconv.Itoa(n)} }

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

		pk, sk := key[dynamoproto.AttrPK].(*types.AttributeValueMemberS), key[dynamoproto.AttrSK].(*types.AttributeValueMemberS)
		if item, ok := f.table[[2]string{pk.Value, sk.Value}]; ok {
			out.Responses[testTable] = append(out.Responses[testTable], item)
		}
	}

	out.UnprocessedKeys = unprocessed.UnprocessedKeys

	return out, nil
}

func (f *fakeClient) Query(
	_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.queries++
	if f.queries == f.failQueryAt {
		return nil, &smithy.GenericAPIError{Code: "ProvisionedThroughputExceededException"}
	}

	pk := in.ExpressionAttributeValues[":pk"].(*types.AttributeValueMemberS).Value
	var keys [][2]string

	if want, ok := in.ExpressionAttributeValues[":sk"].(*types.AttributeValueMemberS); ok {
		if _, found := f.table[[2]string{pk, want.Value}]; found {
			keys = append(keys, [2]string{pk, want.Value})
		}
	} else {
		prefix := in.ExpressionAttributeValues[":prefix"].(*types.AttributeValueMemberS).Value

		for key := range f.table {
			if key[0] == pk && strings.HasPrefix(key[1], prefix) {
				keys = append(keys, key)
			}
		}

		slices.SortFunc(keys, func(a, b [2]string) int { return strings.Compare(a[1], b[1]) })
	}

	start := 0

	if last := in.ExclusiveStartKey; last != nil {
		sk := last[dynamoproto.AttrSK].(*types.AttributeValueMemberS).Value

		for i, key := range keys {
			if key[1] == sk {
				start = i + 1
			}
		}
	}

	end := len(keys)
	if f.pageSize > 0 {
		end = min(end, start+f.pageSize)
	}

	out := &dynamodb.QueryOutput{Count: int32(end - start)}

	if in.Select != types.SelectCount {
		for _, key := range keys[start:end] {
			out.Items = append(out.Items, f.table[key])
		}
	}

	if end < len(keys) {
		out.LastEvaluatedKey = attrs{dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: keys[end-1][1]}}
	}

	return out, nil
}

var errBoom = errors.New("connection refused: endpoint https://dynamodb.example:443")
