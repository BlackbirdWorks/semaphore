package dynamosegment

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Client is the part of the DynamoDB client that the provider calls: a *dynamodb.Client satisfies it.
type Client interface {
	BatchGetItem(
		ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

var _ Client = (*dynamodb.Client)(nil)

// itemKey is the primary key of an item.
type itemKey struct{ pk, sk string }

// item is what a read kept of an item: the ids of a shard item, the attributes of a metadata item.
type item struct {
	ids []string
	raw dynamoproto.Raw
	// bad is true for an item of which a known attribute has a kind that the table model does not allow.
	bad bool
}

// The expression names of the projection: every attribute that a reader needs, so that one projection serves the
// member items (which hold only their key), the shard items and the metadata items of one BatchGetItem.
var projected = []string{
	dynamoproto.AttrPK, dynamoproto.AttrSK, dynamoproto.AttrIDs, dynamoproto.AttrGen, dynamoproto.AttrVersion,
	dynamoproto.AttrUpdatedAt, dynamoproto.AttrMembers, dynamoproto.AttrMode, dynamoproto.AttrLayout,
	dynamoproto.AttrShards, dynamoproto.AttrPending,
}

// projection returns the ProjectionExpression and its attribute names.
func projection() (string, map[string]string) {
	names := make(map[string]string, len(projected))
	text := ""

	for i, attr := range projected {
		ref := "#p" + string(rune('a'+i))
		names[ref] = attr

		if text != "" {
			text += ", "
		}

		text += ref
	}

	return text, names
}

// keyAttrs is the key of an item as the attribute values of a request.
func keyAttrs(key itemKey) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: key.pk},
		dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: key.sk},
	}
}

// keyOf reads the key of an item of a response; false for an item without a string pk and sk.
func keyOf(attrs map[string]types.AttributeValue) (itemKey, bool) {
	pk, okPK := attrs[dynamoproto.AttrPK].(*types.AttributeValueMemberS)
	sk, okSK := attrs[dynamoproto.AttrSK].(*types.AttributeValueMemberS)

	if !okPK || !okSK {
		return itemKey{}, false
	}

	return itemKey{pk: pk.Value, sk: sk.Value}, true
}

// itemOf reads an item of a response: the ids of its set, and its string and number attributes.
func itemOf(attrs map[string]types.AttributeValue) item {
	out := item{raw: dynamoproto.Raw{S: map[string]string{}, N: map[string]string{}}}

	for name, val := range attrs {
		switch typed := val.(type) {
		case *types.AttributeValueMemberSS:
			if name == dynamoproto.AttrIDs {
				out.ids = typed.Value
			} else {
				out.bad = true
			}
		case *types.AttributeValueMemberS:
			out.raw.S[name] = typed.Value
		case *types.AttributeValueMemberN:
			out.raw.N[name] = typed.Value
		default:
			out.bad = true
		}
	}

	return out
}

// fetched is the outcome of the reads of one call.
type fetched struct {
	items map[itemKey]item
	// failed are the keys that were asked and not answered: the call failed, or the service left them unprocessed.
	failed map[itemKey]struct{}
	// class is the most severe class of the failures, ClassNone for none.
	class Class
	// trips is the number of BatchGetItem requests that were sent.
	trips int
}

func (f *fetched) merge(other *fetched) {
	for key, val := range other.items {
		f.items[key] = val
	}

	for key := range other.failed {
		f.failed[key] = struct{}{}
	}

	f.class = max(f.class, other.class)
	f.trips += other.trips
}

// classifier maps the error of a call to its class: the provider knows the contexts and the state of the call.
type classifier func(err error) Class

// fetchKeys reads the items of the keys with BatchGetItem: chunks of 100 keys, in parallel when there are several. The
// keys must be distinct.
func (p *Provider) fetchKeys(
	call context.Context, classify classifier, keys []itemKey, consistent bool,
) fetched {
	out := fetched{items: map[itemKey]item{}, failed: map[itemKey]struct{}{}}

	chunks := slices.Collect(slices.Chunk(keys, dynamoproto.MaxBatchKeys))
	results := make([]fetched, len(chunks))

	if len(chunks) == 1 {
		results[0] = p.fetchChunk(call, classify, chunks[0], consistent)
	} else {
		var wait sync.WaitGroup

		for i := range chunks {
			wait.Add(1)

			go func() {
				defer wait.Done()

				err := panicguard.Call(call, "dynamodb segment read", func() {
					results[i] = p.fetchChunk(call, classify, chunks[i], consistent)
				})
				if err != nil {
					results[i] = lost(chunks[i], ClassUnavailable)
				}
			}()
		}

		wait.Wait()
	}

	for i := range results {
		out.merge(&results[i])
	}

	return out
}

// lost is the outcome of a chunk that gave no answer.
func lost(keys []itemKey, class Class) fetched {
	out := fetched{items: map[itemKey]item{}, failed: make(map[itemKey]struct{}, len(keys)), class: class}
	for _, key := range keys {
		out.failed[key] = struct{}{}
	}

	return out
}

// fetchChunk reads one chunk of at most 100 keys. The keys that the service leaves unprocessed (its limit of 16 MB of
// response, or a throttle of a partition) are asked again at once, at most [MaxUnprocessedRounds] times: what is still
// unprocessed after that is failed, never absent.
func (p *Provider) fetchChunk(
	call context.Context, classify classifier, keys []itemKey, consistent bool,
) fetched {
	out := fetched{items: map[itemKey]item{}, failed: map[itemKey]struct{}{}}
	pending := keys

	for round := 0; round <= MaxUnprocessedRounds && len(pending) > 0; round++ {
		resp, err := p.client.BatchGetItem(call, p.batchInput(pending, consistent))
		out.trips++

		if err != nil {
			failed := lost(pending, classify(err))
			failed.trips = out.trips
			maps.Copy(failed.items, out.items)

			return failed
		}

		for _, attrs := range resp.Responses[p.table] {
			key, ok := keyOf(attrs)
			if !ok {
				out.class = max(out.class, ClassProtocol)

				continue
			}

			out.items[key] = itemOf(attrs)
		}

		pending = nil

		for _, attrs := range resp.UnprocessedKeys[p.table].Keys {
			if key, ok := keyOf(attrs); ok {
				pending = append(pending, key)
			}
		}
	}

	for _, key := range pending {
		out.failed[key] = struct{}{}
	}

	if len(pending) > 0 {
		out.class = max(out.class, ClassUnavailable)
	}

	return out
}

func (p *Provider) batchInput(keys []itemKey, consistent bool) *dynamodb.BatchGetItemInput {
	attrs := make([]map[string]types.AttributeValue, len(keys))
	for i, key := range keys {
		attrs[i] = keyAttrs(key)
	}

	return &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			p.table: {
				Keys:                     attrs,
				ConsistentRead:           aws.Bool(consistent),
				ProjectionExpression:     aws.String(p.projection),
				ExpressionAttributeNames: p.names,
			},
		},
	}
}
