package dynamosegment_test

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

// cachedItem is one entry of the item cache of the fake cluster: the item, or its absence (a negative entry).
type cachedItem struct {
	at    time.Time
	item  attrs
	found bool
}

// daxRequest is what the fake cluster was asked: the number of keys and the read mode.
type daxRequest struct {
	keys       int
	consistent bool
}

// daxShape is the projection of a request: the expression and the names it refers to.
type daxShape struct {
	names      map[string]string
	projection string
}

// fakeDAX is a deterministic fake of a DAX cluster in front of the table of a fakeClient: an item cache with a TTL read
// from the injected clock, negative entries included (DAX caches the absence of an item for the item TTL), and
// strongly consistent reads that pass through and are never cached. A write to the table behind its back changes
// nothing in the cache: that is the case DAX has.
type fakeDAX struct {
	failure  error
	origin   *fakeClient
	clock    *windowClock
	cache    map[[2]string]cachedItem
	onCall   func(ctx context.Context)
	requests []daxRequest
	// shapes is the projection of each request, kept apart from requests so that the rows that compare them stay short.
	shapes []daxShape
	ttl    time.Duration
	// lag is the replica lag of the fill of the item cache: a miss reads the table as it was lag ago (an eventually
	// consistent read that a replica answers late), so a fill made within lag after a write caches the item from
	// before it. The origin must keep the history of its writes (fakeClient.stamp).
	lag time.Duration
	// unprocessed makes the cluster leave every key of a request unprocessed.
	unprocessed bool
	mu          sync.Mutex
}

func newFakeDAX(origin *fakeClient, clock *windowClock, ttl time.Duration) *fakeDAX {
	return &fakeDAX{origin: origin, clock: clock, ttl: ttl, cache: map[[2]string]cachedItem{}}
}

// peekAt reads an item of the fake table as it was at a time, from the history of the writes; without history it is the
// current state.
func (f *fakeClient) peekAt(partition, sortKey string, when time.Time) (attrs, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	id := [2]string{partition, sortKey}
	states := f.history[id]

	if f.stamp == nil || states == nil {
		item, ok := f.table[id]

		return item, ok
	}

	var out written

	for _, state := range states {
		if !state.at.After(when) {
			out = state
		}
	}

	return out.item, out.found
}

// peek reads an item of the fake table without counting a request.
func (f *fakeClient) peek(partition, sortKey string) (attrs, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	item, ok := f.table[[2]string{partition, sortKey}]

	return item, ok
}

func (d *fakeDAX) BatchGetItem(
	ctx context.Context, input *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	if d.onCall != nil {
		d.onCall(ctx)
	}

	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("call: %w", err)
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	req := input.RequestItems[testTable]
	consistent := req.ConsistentRead != nil && *req.ConsistentRead
	d.requests = append(d.requests, daxRequest{keys: len(req.Keys), consistent: consistent})
	d.shapes = append(d.shapes, daxShape{
		projection: aws.ToString(req.ProjectionExpression), names: req.ExpressionAttributeNames,
	})

	if d.failure != nil {
		return nil, d.failure
	}

	if d.unprocessed {
		return &dynamodb.BatchGetItemOutput{
			UnprocessedKeys: map[string]types.KeysAndAttributes{testTable: {Keys: req.Keys}},
		}, nil
	}

	now := d.clock.Now()
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{testTable: {}}}

	for _, key := range req.Keys {
		id := [2]string{text(key[dynamoproto.AttrPK]), text(key[dynamoproto.AttrSK])}

		entry, hit := d.cache[id]
		if consistent || !hit || !now.Before(entry.at.Add(d.ttl)) {
			item, found := d.origin.peekAt(id[0], id[1], now.Add(-d.lag))
			if consistent {
				item, found = d.origin.peek(id[0], id[1]) // a strongly consistent read is never behind
			}

			entry = cachedItem{at: now, item: item, found: found}

			if !consistent {
				d.cache[id] = entry
			}
		}

		if entry.found {
			out.Responses[testTable] = append(out.Responses[testTable], entry.item)
		}
	}

	return out, nil
}

func (d *fakeDAX) Query(
	context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.requests = append(d.requests, daxRequest{keys: -1}) // the provider must never send a Query here

	return &dynamodb.QueryOutput{}, nil
}

// ask is another relay of the same cluster that looks a key up through it (an eventually consistent read): it fills the
// item cache like any lookup does.
func (d *fakeDAX) ask(ctx context.Context, partition, sortKey string) error {
	_, err := d.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		testTable: {Keys: []map[string]types.AttributeValue{{
			dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: partition},
			dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: sortKey},
		}}},
	}})

	return err
}

func (d *fakeDAX) asked() []daxRequest {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]daxRequest(nil), d.requests...)
}

func (d *fakeDAX) projections() []daxShape {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]daxShape(nil), d.shapes...)
}

func (d *fakeDAX) fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.failure = err
}
