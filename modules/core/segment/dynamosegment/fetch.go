package dynamosegment

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// backoffFloor is the least share of the backoff that a draw leaves.
const backoffFloor = 0.5

var _ Client = (*dynamodb.Client)(nil)

// Client is the part of the DynamoDB client that the provider calls: a *dynamodb.Client satisfies it.
type Client interface {
	BatchGetItem(
		ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

// itemKey is the primary key of an item.
type itemKey struct{ pk, sk string }

// item is what a read kept of an item: the ids of the set item, the attributes of a metadata item.
type item struct {
	raw dynamoproto.Raw
	ids []string
	// ignored are the informational attributes of a metadata item (mode, layout, pending) that have a type that
	// cannot be read as text: they count as absent and do not make the item bad.
	ignored []string
	bad     bool
	// idsBad is true when the item has an attribute ids that is not a String Set and not NULL. An absent attribute and a
	// NULL are not bad: the service removes the attribute when its last member is deleted, and a writer may store NULL
	// for an emptied set, so an item without ids is an empty set. An empty List is bad: a List is never a valid ids.
	idsBad bool
}

// fetched is the outcome of the reads of one call.
type fetched struct {
	items map[itemKey]item
	// failed are the keys that were asked and not answered: the call failed, or the service left them unprocessed.
	failed map[itemKey]struct{}
	// cause is the cause of the failure that set class, empty for none.
	cause Cause
	// class is the most severe class of the failures, ClassNone for none.
	class Class
	// trips is the number of BatchGetItem requests that were sent.
	trips int
}

// classifier maps the error of a call to its class: the provider knows the contexts and the state of the call.
type classifier func(err error) Class

// The expression names of the projection: every attribute that a reader needs, so that one projection serves the
// member items (which hold only their key), the set items and the metadata items of one BatchGetItem.
func projectedAttrs() []string {
	return []string{
		dynamoproto.AttrPK, dynamoproto.AttrSK, dynamoproto.AttrIDs, dynamoproto.AttrVersion,
		dynamoproto.AttrUpdatedAt, dynamoproto.AttrMembers, dynamoproto.AttrMode, dynamoproto.AttrLayout,
		dynamoproto.AttrPending, dynamoproto.AttrFormat, dynamoproto.AttrNormalize, dynamoproto.AttrMaxIDBytes,
		dynamoproto.AttrWriter,
	}
}

// projection returns the ProjectionExpression and its attribute names.
func projection() (string, map[string]string) {
	projected := projectedAttrs()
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
	partition, okPart := attrs[dynamoproto.AttrPK].(*types.AttributeValueMemberS)
	sortKey, okSort := attrs[dynamoproto.AttrSK].(*types.AttributeValueMemberS)

	if !okPart || !okSort {
		return itemKey{}, false
	}

	return itemKey{pk: partition.Value, sk: sortKey.Value}, true
}

// isInformational reports whether an attribute of a metadata item never decides whether the item is readable.
func isInformational(name string) bool {
	return name == dynamoproto.AttrMode || name == dynamoproto.AttrLayout || name == dynamoproto.AttrPending ||
		name == dynamoproto.AttrNormalize || name == dynamoproto.AttrMaxIDBytes || name == dynamoproto.AttrWriter
}

// itemOf reads an item of a response: the ids of its set, and its string and number attributes.
func itemOf(attrs map[string]types.AttributeValue) item {
	var out item

	for name, val := range attrs {
		if name == dynamoproto.AttrIDs {
			out.takeIDs(val)

			continue
		}

		out.takeAttr(name, val)
	}

	return out
}

// takeIDs reads the ids attribute: a String Set, or NULL for an emptied set.
func (it *item) takeIDs(val types.AttributeValue) {
	switch typed := val.(type) {
	case *types.AttributeValueMemberSS:
		it.ids = typed.Value
	case *types.AttributeValueMemberNULL:
		// NULL is absent: a writer or a hand edit may store it for an emptied set
	default:
		it.bad, it.idsBad = true, true
	}
}

// takeAttr keeps a string or number attribute in the raw item. The maps are made by the first attribute of their kind.
func (it *item) takeAttr(name string, val types.AttributeValue) {
	switch typed := val.(type) {
	case *types.AttributeValueMemberS:
		if name == dynamoproto.AttrPK || name == dynamoproto.AttrSK {
			return // the key of the item is kept apart (itemKey): nothing reads these two from the raw item
		}

		if it.raw.S == nil {
			it.raw.S = map[string]string{}
		}

		it.raw.S[name] = typed.Value
	case *types.AttributeValueMemberN:
		if it.raw.N == nil {
			it.raw.N = map[string]string{}
		}

		it.raw.N[name] = typed.Value
	default:
		switch {
		case name == dynamoproto.AttrFormat:
			it.raw.FormatBadType = true
		case isInformational(name):
			it.ignored = append(it.ignored, name)
		default:
			it.bad = true
		}
	}
}

// fail marks the key as asked and not answered; it makes the map the first time.
func (f *fetched) fail(key itemKey) {
	if f.failed == nil {
		f.failed = map[itemKey]struct{}{}
	}

	f.failed[key] = struct{}{}
}

func (f *fetched) merge(other *fetched) {
	maps.Copy(f.items, other.items)

	for key := range other.failed {
		f.failed[key] = struct{}{}
	}

	if other.class != ClassNone && (f.class == ClassNone || other.class < f.class) {
		f.cause = other.cause
	}

	f.class = worse(f.class, other.class)
	f.trips += other.trips
}

// worse is the more severe of the failure classes of two chunks: the lowest non-none one (a caller that left comes
// before a store that failed), as the other providers and the lookup aggregation rank them. ClassNone is neutral.
func worse(first, second Class) Class {
	switch {
	case first == ClassNone:
		return second
	case second == ClassNone:
		return first
	}

	return min(first, second)
}

// fetchKeys reads the items of the keys with BatchGetItem: chunks of 100 keys, at most [MaxParallelChunks] of them in
// flight at once. The keys must be distinct.
func (p *Provider) fetchKeys(
	call context.Context, classify classifier, keys []itemKey, consistent bool,
) fetched {
	return p.fetchFrom(call, p.client, classify, keys, consistent)
}

// fetchFrom is [Provider.fetchKeys] through the given client: the plain one or the accelerated one.
func (p *Provider) fetchFrom(
	call context.Context, client Client, classify classifier, keys []itemKey, consistent bool,
) fetched {
	if len(keys) <= dynamoproto.MaxBatchKeys {
		return p.fetchChunk(call, client, classify, keys, consistent) // one chunk: nothing to merge
	}

	out := fetched{items: map[itemKey]item{}, failed: map[itemKey]struct{}{}}

	chunks := slices.Collect(slices.Chunk(keys, dynamoproto.MaxBatchKeys))
	results := make([]fetched, len(chunks))

	var (
		wait sync.WaitGroup
		next atomic.Int64
	)

	for range min(MaxParallelChunks, len(chunks)) {
		wait.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= len(chunks) {
					return
				}

				err := panicguard.Call(call, "dynamodb segment read", func() {
					results[i] = p.fetchChunk(call, client, classify, chunks[i], consistent)
				})
				if err != nil {
					results[i] = lost(chunks[i], ClassUnavailable)
				}
			}
		})
	}

	wait.Wait()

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
// response, or a throttle of a partition) are asked again after a short jittered wait that the deadline of the call
// bounds, at most [MaxUnprocessedRounds] times: what is still unprocessed after that is failed, never absent. Every key
// that was asked ends answered (an item, or absence told by a complete response) or failed: a response that holds an
// item or an unprocessed entry whose key cannot be read fails every key of the chunk that has no item, as a protocol
// failure.
func (p *Provider) fetchChunk(
	call context.Context, client Client, classify classifier, keys []itemKey, consistent bool,
) fetched {
	// failed stays nil until a key fails: a chunk that answers every key (the common one) never allocates it
	out := fetched{items: make(map[itemKey]item, len(keys))}
	pending := keys
	malformed := false

	for round := 0; round <= MaxUnprocessedRounds && len(pending) > 0; round++ {
		if round > 0 {
			err := p.wait(call, p.backoff(round))
			if err != nil {
				return withCause(chunkLost(&out, keys, pending, malformed, classify(err)), err)
			}
		}

		resp, err := client.BatchGetItem(call, p.batchInput(pending, consistent))
		out.trips++

		if err != nil {
			return withCause(chunkLost(&out, keys, pending, malformed, classify(err)), err)
		}

		var bad bool

		pending, bad = p.takeResponse(resp, &out)
		malformed = malformed || bad
	}

	if malformed {
		for _, key := range keys {
			if _, answered := out.items[key]; !answered {
				out.fail(key)
			}
		}

		out.class = worse(out.class, ClassProtocol)

		return out
	}

	for _, key := range pending {
		out.fail(key)
	}

	if len(pending) > 0 {
		out.class = worse(out.class, ClassUnavailable)
	}

	return out
}

// takeResponse keeps the items of a response and returns the keys that it left unprocessed; the second value is true
// when an item or an unprocessed entry has no key that can be read.
func (p *Provider) takeResponse(resp *dynamodb.BatchGetItemOutput, out *fetched) ([]itemKey, bool) {
	malformed := false

	for _, attrs := range resp.Responses[p.table] {
		key, ok := keyOf(attrs)
		if !ok {
			malformed = true

			continue
		}

		out.items[key] = itemOf(attrs)
	}

	var pending []itemKey

	for _, attrs := range resp.UnprocessedKeys[p.table].Keys {
		if key, ok := keyOf(attrs); ok {
			pending = append(pending, key)
		} else {
			malformed = true
		}
	}

	return pending, malformed
}

// withCause tells what the error of the call was.
func withCause(out fetched, err error) fetched {
	out.cause = causeOf(err)

	return out
}

// chunkLost is the outcome of a chunk whose call failed: the keys that are asked now are failed, the items that an
// earlier round read are kept. When an earlier response was malformed too, every key of the chunk without an item is
// failed, as for a chunk that ends normally.
func chunkLost(out *fetched, keys, pending []itemKey, malformed bool, class Class) fetched {
	failed := lost(pending, class)
	failed.trips = out.trips
	maps.Copy(failed.items, out.items)

	if malformed {
		for _, key := range keys {
			if _, answered := failed.items[key]; !answered {
				failed.failed[key] = struct{}{}
			}
		}

		failed.class = worse(failed.class, ClassProtocol)
	}

	return failed
}

// backoff is the wait before the re-ask of a round: [UnprocessedBackoff] doubled for each earlier re-ask, scaled by a
// draw in [0.5, 1) so that the relays that were throttled together do not ask together again.
func (p *Provider) backoff(round int) time.Duration {
	base := UnprocessedBackoff << (round - 1)

	return time.Duration(float64(base) * (backoffFloor + (1-backoffFloor)*jitter.Clamp(p.jitter())))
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
