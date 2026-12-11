package dynamosegment_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

const (
	testTable = "semaphore_flags"
	// codeDenied is the code of the service for a request that the credentials do not allow.
	codeDenied = "AccessDeniedException"
	// codeUnknown is the code that the DAX client of the library gives to an error it cannot name.
	codeUnknown = "Unknown"
)

// attrs is the attributes of an item of the fake table.
type attrs = map[string]types.AttributeValue

// fakeClient is a deterministic fake of the two calls that the provider makes: an in-memory table, with the limits of
// the service that matter (100 keys for a BatchGetItem, a page size for Query) and faults a test arranges.
type fakeClient struct {
	failBatch error
	failSegs  map[string]bool
	// failKeys fails a whole request that asks for the partition key, with the error.
	failKeys map[string]error
	hold     chan struct{}
	entered  chan struct{}
	table    map[[2]string]attrs
	// hook (optional) runs at the start of each call that can be held, before the lock.
	hook func(ctx context.Context)
	// stamp (optional) reads the time of the writes, which are then kept in history for [fakeClient.peekAt].
	stamp       func() time.Time
	history     map[[2]string][]written
	extraItems  []attrs
	consistents []bool
	extraUnproc []attrs
	batches     []int
	leave       []int
	failQueryAt int
	queries     int
	mu          sync.Mutex
	sawTooBig   atomic.Bool
}

// written is one state of an item of the fake table: the item, or its absence, from a time on.
type written struct {
	at    time.Time
	item  attrs
	found bool
}

func newFake() *fakeClient {
	return &fakeClient{table: map[[2]string]attrs{}, failSegs: map[string]bool{}}
}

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

var errBoom = errors.New("connection refused: endpoint https://dynamodb.example:443")

const hangBuffer = 64

func (f *fakeClient) BatchGetItem(
	ctx context.Context, input *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	err := f.waitIfHeld(ctx)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	req := input.RequestItems[testTable]
	f.batches = append(f.batches, len(req.Keys))
	f.consistents = append(f.consistents, req.ConsistentRead != nil && *req.ConsistentRead)

	if f.failBatch != nil {
		return nil, f.failBatch
	}

	for _, key := range req.Keys {
		if failure, ok := f.failKeys[text(key[dynamoproto.AttrPK])]; ok {
			return nil, failure
		}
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
		if i >= len(req.Keys)-leave || f.segFails(text(key[dynamoproto.AttrPK])) {
			kept := unprocessed.UnprocessedKeys[testTable]
			kept.Keys = append(kept.Keys, key)
			unprocessed.UnprocessedKeys[testTable] = kept

			continue
		}

		if item, ok := f.table[[2]string{text(key[dynamoproto.AttrPK]), text(key[dynamoproto.AttrSK])}]; ok {
			out.Responses[testTable] = append(out.Responses[testTable], item)
		}
	}

	out.Responses[testTable] = append(out.Responses[testTable], f.extraItems...)

	if len(f.extraUnproc) > 0 {
		kept := unprocessed.UnprocessedKeys[testTable]
		kept.Keys = append(kept.Keys, f.extraUnproc...)
		unprocessed.UnprocessedKeys[testTable] = kept
	}

	out.UnprocessedKeys = unprocessed.UnprocessedKeys

	return out, nil
}

func (f *fakeClient) Query(
	ctx context.Context, input *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	err := f.waitIfHeld(ctx)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.failBatch != nil {
		return nil, f.failBatch
	}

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

// Fail makes every call fail until Heal (segmenttest.Backend).
func (f *fakeClient) Fail() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failBatch = errBoom
}

// FailSegment leaves every key of the segment unprocessed until Heal (segmenttest.Backend).
func (f *fakeClient) FailSegment(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failSegs[name] = true
}

// Hang makes the following calls wait until their context ends or Release (segmenttest.Backend).
func (f *fakeClient) Hang() <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.hold = make(chan struct{})
	f.entered = make(chan struct{}, hangBuffer)

	return f.entered
}

// Release lets the held calls go on and stops holding (segmenttest.Backend).
func (f *fakeClient) Release() {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.hold != nil {
		close(f.hold)
		f.hold = nil
	}
}

// Heal undoes Fail and FailSegment (segmenttest.Backend).
func (f *fakeClient) Heal() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failBatch = nil
	clear(f.failSegs)
}

func (f *fakeClient) put(partition, sortKey string, more attrs) {
	f.mu.Lock()
	defer f.mu.Unlock()

	item := attrs{
		dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: partition},
		dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: sortKey},
	}
	maps.Copy(item, more)

	f.table[[2]string{partition, sortKey}] = item
	f.noteLocked([2]string{partition, sortKey}, item, true)
}

// noteLocked keeps the new state of an item with the time of the write. The caller holds the lock.
func (f *fakeClient) noteLocked(id [2]string, item attrs, found bool) {
	if f.stamp == nil {
		return
	}

	if f.history == nil {
		f.history = map[[2]string][]written{}
	}

	f.history[id] = append(f.history[id], written{at: f.stamp(), item: item, found: found})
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

// segFails reports whether the partition belongs to a segment that Backend.FailSegment marked: the service leaves
// every key of it unprocessed. The caller holds the lock.
func (f *fakeClient) segFails(partition string) bool {
	rest, ok := strings.CutPrefix(partition, dynamoproto.Namespace+"#")
	if !ok {
		return false
	}

	name, _, _ := strings.Cut(rest, "#")

	return f.failSegs[name]
}

// waitIfHeld blocks a call while Hang is in force, until Release or the end of the context of the call.
func (f *fakeClient) waitIfHeld(ctx context.Context) error {
	if f.hook != nil {
		f.hook(ctx)
	}

	err := ctx.Err() // the SDK does not send a request for an ended context
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	f.mu.Lock()
	hold, entered := f.hold, f.entered
	f.mu.Unlock()

	if hold == nil {
		return nil
	}

	entered <- struct{}{}

	select {
	case <-hold:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("held call: %w", ctx.Err())
	}
}

// remove deletes an item of the fake table.
func (f *fakeClient) remove(partition, sortKey string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.table, [2]string{partition, sortKey})
	f.noteLocked([2]string{partition, sortKey}, nil, false)
}
