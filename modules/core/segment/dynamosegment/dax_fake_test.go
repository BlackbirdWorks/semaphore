package dynamosegment_test

import (
	"context"
	"fmt"
	"sync"
	"time"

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
	ttl      time.Duration
	mu       sync.Mutex
}

func newFakeDAX(origin *fakeClient, clock *windowClock, ttl time.Duration) *fakeDAX {
	return &fakeDAX{origin: origin, clock: clock, ttl: ttl, cache: map[[2]string]cachedItem{}}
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

	if d.failure != nil {
		return nil, d.failure
	}

	now := d.clock.Now()
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{testTable: {}}}

	for _, key := range req.Keys {
		id := [2]string{text(key[dynamoproto.AttrPK]), text(key[dynamoproto.AttrSK])}

		entry, hit := d.cache[id]
		if consistent || !hit || !now.Before(entry.at.Add(d.ttl)) {
			item, found := d.origin.peek(id[0], id[1])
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

func (d *fakeDAX) asked() []daxRequest {
	d.mu.Lock()
	defer d.mu.Unlock()

	return append([]daxRequest(nil), d.requests...)
}

func (d *fakeDAX) fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.failure = err
}
