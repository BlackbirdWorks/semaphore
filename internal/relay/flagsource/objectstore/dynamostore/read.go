package dynamostore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
)

const (
	// maxBatchKeys is the most keys one BatchGetItem takes.
	maxBatchKeys = 100
	// maxBatchRounds bounds the calls for one chunk of keys: the first and the retries of what the service left
	// unprocessed.
	maxBatchRounds = 5
	// firstBackoff and maxBackoff bound the wait before a retry of unprocessed keys (it doubles each round).
	firstBackoff = 50 * time.Millisecond
	maxBackoff   = time.Second
)

// The expression names and values of the queries.
const (
	namePK     = "#pk"
	nameSK     = "#sk"
	nameUpd    = "#upd"
	valuePK    = ":pk"
	valuePrefx = ":prefix"
	valueSince = ":since"
)

// errIndexUnusable is the cause of a failed call to the index changed that no retry mends.
var errIndexUnusable = errors.New("dynamostore: the index cannot be used")

// client is the part of the DynamoDB client the store calls: *dynamodb.Client satisfies it.
type client interface {
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	BatchGetItem(
		ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
	) (*dynamodb.BatchGetItemOutput, error)
}

var _ client = (*dynamodb.Client)(nil)

// harvest is what a read collected: the items for the delta set (the unreadable ones among them, marked), how many items
// were left out (see [itemState]) and the size of the definitions, against the size limit of the file.
type harvest struct {
	items   []deltaset.Item
	notFlag int
	size    int64
}

// add maps the items of one answer.
func (h *harvest) add(attrs []map[string]types.AttributeValue, limit int64) error {
	for _, one := range attrs {
		item, state := itemOf(one)
		if state == itemNoKey {
			h.notFlag++

			continue
		}

		if state == itemBroken {
			h.items = append(h.items, item)

			continue
		}

		h.size += int64(len(item.Key) + len(item.Definition))
		if h.size > limit {
			return objectstore.ErrTooLarge
		}

		h.items = append(h.items, item)
	}

	return nil
}

// reader is one pass of a store over one file: the client, the clock of the pass and the limit.
type reader struct {
	store  *Store
	client client
	clock  *storeClock
	// known tells whether the store knows the item of a flag key with that update time already: the delta set holds it,
	// or it was found unreadable at that update time.
	known func(key string, listed int64) bool
	pk    string
	limit int64
}

// skPrefix is the prefix of the sort key of every flag of a file, taken from the key schema package, which keeps it to
// itself: the sort key of any flag, less that flag.
func skPrefix() string {
	probe := "x"

	key, err := dynamokey.NewKey("f", probe)
	if err != nil {
		return ""
	}

	return strings.TrimSuffix(key.SK(), probe)
}

// full reads every flag item of the file from the table, consistently, a page at a time. The last page may be empty
// whatever the pages before it held: only a missing LastEvaluatedKey ends the read.
func (r *reader) full(ctx context.Context) (harvest, error) {
	var got harvest

	input := &dynamodb.QueryInput{
		TableName:      aws.String(r.store.table),
		ConsistentRead: aws.Bool(true),
		KeyConditionExpression: aws.String(
			namePK + " = " + valuePK + " AND begins_with(" + nameSK + ", " + valuePrefx + ")",
		),
		ExpressionAttributeNames: map[string]string{namePK: dynamokey.AttrPK, nameSK: dynamokey.AttrSK},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			valuePK:    &types.AttributeValueMemberS{Value: r.pk},
			valuePrefx: &types.AttributeValueMemberS{Value: skPrefix()},
		},
	}

	for {
		out, err := r.query(ctx, input)
		if err != nil {
			return harvest{}, err
		}

		err = got.add(out.Items, r.limit)
		if err != nil {
			return harvest{}, err
		}

		if len(out.LastEvaluatedKey) == 0 {
			return got, nil
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// delta reads the items changed since the time: the keys from the index changed (eventually consistent, keys only),
// then those items from the table with consistent reads. A key the index lists and the table no longer has is left
// out of the delta: it is an item that was removed without a tombstone (or whose tombstone expired), which a delta
// cannot tell from a late index and which the full read of the reconcile settles; reporting it as deleted could drop a
// live item that a lagging index still shows under an older key state.
func (r *reader) delta(ctx context.Context, since int64) (harvest, error) {
	keys, err := r.changedKeys(ctx, since)
	if err != nil {
		return harvest{}, err
	}

	var got harvest

	for chunk := range slices.Chunk(keys, maxBatchKeys) {
		attrs, fetchErr := r.fetch(ctx, chunk)
		if fetchErr != nil {
			return harvest{}, fetchErr
		}

		err = got.add(attrs, r.limit)
		if err != nil {
			return harvest{}, err
		}
	}

	return got, nil
}

// changedKeys lists the keys of the items with an update time of since or later, a page at a time.
func (r *reader) changedKeys(ctx context.Context, since int64) ([]map[string]types.AttributeValue, error) {
	input := &dynamodb.QueryInput{
		TableName:                aws.String(r.store.table),
		IndexName:                aws.String(dynamokey.IndexChanged),
		KeyConditionExpression:   aws.String(namePK + " = " + valuePK + " AND " + nameUpd + " >= " + valueSince),
		ExpressionAttributeNames: map[string]string{namePK: dynamokey.AttrPK, nameUpd: dynamokey.AttrUpd},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			valuePK:    &types.AttributeValueMemberS{Value: r.pk},
			valueSince: &types.AttributeValueMemberN{Value: strconv.FormatInt(since, 10)},
		},
	}

	var (
		keys []map[string]types.AttributeValue
		seen = map[string]bool{}
	)

	for {
		out, err := r.query(ctx, input)
		if err != nil {
			return nil, indexFailure(err)
		}

		for _, item := range out.Items {
			sortKey, isString := item[dynamokey.AttrSK].(*types.AttributeValueMemberS)
			if !isString || seen[sortKey.Value] {
				continue
			}

			seen[sortKey.Value] = true

			if r.holds(sortKey.Value, item[dynamokey.AttrUpd]) {
				continue
			}

			keys = append(keys, map[string]types.AttributeValue{
				dynamokey.AttrPK: &types.AttributeValueMemberS{Value: r.pk},
				dynamokey.AttrSK: sortKey,
			})
		}

		if len(out.LastEvaluatedKey) == 0 {
			return keys, nil
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// holds tells whether the item that the index lists for the sort key is known already (see [reader.known]) and old
// enough not to be read again: its update time is older than the store time of the pass less the overlap. A newer item
// is read at every pass, so that a rewrite at the same update time (a higher revision, a live item over a tombstone) is
// seen while it is recent; with no store time nothing is skipped. After about the overlap of quiet a pass is one Query
// and no batch read. A rewrite at the same update time of an item older than that is seen at the next full read.
func (r *reader) holds(sortKey string, upd types.AttributeValue) bool {
	listed := updateOf(upd)
	if listed <= 0 {
		return false
	}

	key, err := dynamokey.ParseKey(r.pk, sortKey)
	if err != nil {
		return false
	}

	now, has := r.clock.now()
	if !has || listed >= now-r.store.overlap.Milliseconds() {
		return false
	}

	return r.known(key.Flag(), listed)
}

// indexFailure marks the failure of a call to the index that no retry mends: a refused request (the index is missing,
// or its name or key schema is wrong), a refused permission, or an answer that the resource is not found (real
// DynamoDB says ValidationException for a missing index, an emulator may say ResourceNotFoundException). The pass reads
// the file in full instead; when the table itself is missing, that read fails as not found and the flags stay.
func indexFailure(err error) error {
	fetch, isFetch := errors.AsType[*objectstore.FetchError](err)
	if (isFetch && fetch.Reason == objectstore.ReasonDenied) || errors.Is(err, objectstore.ErrNotFound) {
		return fmt.Errorf("%w: %w", errIndexUnusable, err)
	}

	return err
}

// fetch reads the items of up to [maxBatchKeys] keys from the table, consistently. What the service leaves
// unprocessed is asked again after a wait, up to [maxBatchRounds] calls; the order of the answer is not relied on.
func (r *reader) fetch(
	ctx context.Context,
	keys []map[string]types.AttributeValue,
) ([]map[string]types.AttributeValue, error) {
	var items []map[string]types.AttributeValue

	pending := keys

	for round := range maxBatchRounds {
		out, err := r.batch(ctx, pending)
		if err != nil {
			return nil, err
		}

		items = append(items, out.Responses[r.store.table]...)
		pending = out.UnprocessedKeys[r.store.table].Keys

		if len(pending) == 0 {
			return items, nil
		}

		if round+1 == maxBatchRounds {
			break
		}

		err = r.store.wait(ctx, round)
		if err != nil {
			return nil, classify(ctx, err)
		}
	}

	return nil, &objectstore.FetchError{
		Err: fmt.Errorf(
			"%w: keys were left unprocessed",
			ErrUnavailable,
		),
		Reason:    objectstore.ReasonError,
		Retryable: true,
	}
}

// query sends one Query bounded by the request timeout of a page.
func (r *reader) query(ctx context.Context, input *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
	pageCtx, cancel := context.WithTimeout(ctx, r.store.timeout)
	defer cancel()

	out, err := r.client.Query(pageCtx, input, r.clock.option)

	return out, answered(pageCtx, err)
}

// batch sends one BatchGetItem bounded by the request timeout of a page.
func (r *reader) batch(
	ctx context.Context,
	keys []map[string]types.AttributeValue,
) (*dynamodb.BatchGetItemOutput, error) {
	pageCtx, cancel := context.WithTimeout(ctx, r.store.timeout)
	defer cancel()

	out, err := r.client.BatchGetItem(pageCtx, &dynamodb.BatchGetItemInput{
		RequestItems: map[string]types.KeysAndAttributes{
			r.store.table: {Keys: keys, ConsistentRead: aws.Bool(true)},
		},
	}, r.clock.option)

	return out, answered(pageCtx, err)
}

// answered is the error of a call, or nil for an answer that can be trusted. A call whose context ended is a failure
// even when the SDK returned no error: the SDK has been seen to read a body that the cancellation cut short as an
// empty answer, and an empty page that ends the read would be a file with no flag in it.
func answered(ctx context.Context, err error) error {
	if err != nil || ctx.Err() != nil {
		return classify(ctx, err)
	}

	return nil
}

// defaultBackoff is the wait before the retry of unprocessed keys after the round (0 is the first): it doubles up to a
// second.
func defaultBackoff(round int) time.Duration {
	return min(firstBackoff*time.Duration(1<<round), maxBackoff)
}
