package dynamodbstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/segseam"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// errStopCount ends the count of a query early.
var errStopCount = errors.New("stop counting")

// Scan gives every member id a page at a time. A set segment is one consistent read of its item. A keys segment is a
// paged Query of the index members_idx.
func (s *Store) Scan(ctx context.Context, ref *store.Ref, page func(ids []string) error) error {
	name, err := refName(ref)
	if err != nil {
		return err
	}

	if ref.Layout != store.LayoutKeys {
		item, getErr := s.getItem(ctx, setKeyOf(name))
		if getErr != nil {
			return getErr
		}

		for chunk := range slices.Chunk(idsOf(item), setPageSize) {
			err = page(chunk)
			if err != nil {
				return err
			}
		}

		return nil
	}

	return s.queryIndex(ctx, name, false, func(items []map[string]types.AttributeValue, _ int32, _ bool) error {
		ids := make([]string, 0, len(items))

		for _, item := range items {
			if mid, ok := item[dynamoproto.AttrMID].(*types.AttributeValueMemberS); ok {
				ids = append(ids, mid.Value)
			}
		}

		if len(ids) == 0 {
			return nil
		}

		return page(ids)
	})
}

// queryIndex runs the paged Query of the index for the segment and hands each page (items, or only the count) to each;
// each returning an error stops the query.
func (s *Store) queryIndex(
	ctx context.Context, name string, countOnly bool,
	each func(items []map[string]types.AttributeValue, count int32, hasMore bool) error,
) error {
	var start map[string]types.AttributeValue

	for {
		input := &dynamodb.QueryInput{
			TableName: aws.String(s.table), IndexName: aws.String(dynamoproto.IndexMembers),
			KeyConditionExpression:    aws.String("#s = :seg"),
			ExpressionAttributeNames:  map[string]string{"#s": dynamoproto.AttrSeg},
			ExpressionAttributeValues: map[string]types.AttributeValue{":seg": str(dynamoproto.MetaPK(name))},
			ExclusiveStartKey:         start,
		}
		if countOnly {
			input.Select = types.SelectCount
		}

		out, err := s.api.Query(ctx, input)
		if err != nil {
			return fmt.Errorf("query the index: %w", err)
		}

		hasMore := len(out.LastEvaluatedKey) > 0

		err = each(out.Items, out.Count, hasMore)
		if err != nil {
			return err
		}

		if !hasMore {
			return nil
		}

		start = out.LastEvaluatedKey
	}
}

// Count counts the members, and for a keys segment stops at limit (more is then true only if more pages remain).
func (s *Store) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	name, err := refName(ref)
	if err != nil {
		return 0, false, err
	}

	if ref.Layout != store.LayoutKeys {
		item, getErr := s.getItem(ctx, setKeyOf(name))
		if getErr != nil {
			return 0, false, getErr
		}

		return int64(len(idsOf(item))), false, nil
	}

	var total int64

	err = s.queryIndex(ctx, name, true, func(_ []map[string]types.AttributeValue, count int32, hasMore bool) error {
		total += int64(count)
		if limit > 0 && total >= int64(limit) && hasMore {
			return errStopCount
		}

		return nil
	})
	if errors.Is(err, errStopCount) {
		return total, true, nil
	}

	return total, false, err
}

// Contains tells for each id whether it is a member, with consistent reads.
func (s *Store) Contains(ctx context.Context, ref *store.Ref, ids []string) ([]bool, error) {
	name, err := refName(ref)
	if err != nil {
		return nil, err
	}

	out := make([]bool, len(ids))
	if len(ids) == 0 {
		return out, nil
	}

	if ref.Layout != store.LayoutKeys {
		item, getErr := s.getItem(ctx, setKeyOf(name))
		if getErr != nil {
			return nil, getErr
		}

		have := make(map[string]struct{})
		for _, id := range idsOf(item) {
			have[id] = struct{}{}
		}

		for i, id := range ids {
			_, out[i] = have[id]
		}

		return out, nil
	}

	present, err := s.existing(ctx, name, ids)
	if err != nil {
		return nil, err
	}

	for i, id := range ids {
		_, out[i] = present[id]
	}

	return out, nil
}

// existing reads which of the ids have a member item, with BatchGetItem (consistent, key only), 100 ids per request. An
// id that cannot be a member is not asked for.
func (s *Store) existing(ctx context.Context, name string, ids []string) (map[string]struct{}, error) {
	present := make(map[string]struct{}, len(ids))
	asked := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))

	for _, id := range ids {
		if _, dup := seen[id]; dup || dynamoproto.CheckID(id) != nil {
			continue
		}

		seen[id] = struct{}{}

		asked = append(asked, id)
	}

	for chunk := range slices.Chunk(asked, dynamoproto.MaxBatchKeys) {
		err := s.getChunk(ctx, name, chunk, present)
		if err != nil {
			return nil, err
		}
	}

	return present, nil
}

// noteMembers adds to present the ids of the member items among the items read: the ones whose partition key starts
// with prefix.
func noteMembers(items []map[string]types.AttributeValue, prefix string, present map[string]struct{}) {
	for _, item := range items {
		pk, ok := item[dynamoproto.AttrPK].(*types.AttributeValueMemberS)
		if !ok {
			continue
		}

		if id, isMember := strings.CutPrefix(pk.Value, prefix); isMember {
			present[id] = struct{}{}
		}
	}
}

func (s *Store) getChunk(ctx context.Context, name string, ids []string, present map[string]struct{}) error {
	keys := make([]map[string]types.AttributeValue, 0, len(ids))
	prefix := dynamoproto.MetaPK(name) + "#" // built once: the start of the key of every member item

	for _, id := range ids {
		err := dynamoproto.CheckID(id)
		if err != nil {
			return fmt.Errorf("member id: %w", err)
		}

		keys = append(keys, keyOf(prefix+id, dynamoproto.SKMember))
	}

	request := map[string]types.KeysAndAttributes{s.table: {
		Keys: keys, ConsistentRead: aws.Bool(true), ProjectionExpression: aws.String("#pk"),
		ExpressionAttributeNames: map[string]string{"#pk": dynamoproto.AttrPK},
	}}

	for try := range maxUnprocessedTries {
		out, err := s.api.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: request})
		if err != nil {
			return fmt.Errorf("BatchGetItem: %w", err)
		}

		noteMembers(out.Responses[s.table], prefix, present)

		if len(out.UnprocessedKeys) == 0 {
			return nil
		}

		request = out.UnprocessedKeys

		if try == maxUnprocessedTries-1 {
			break // the last try: no pause before the error
		}

		err = segseam.Wait(ctx, unprocessedDelay<<try)
		if err != nil {
			return fmt.Errorf("BatchGetItem: %w", err)
		}
	}

	return fmt.Errorf("BatchGetItem: %w", ErrUnprocessed)
}
