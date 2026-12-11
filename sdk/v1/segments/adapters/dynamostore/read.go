package dynamostore

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// errStopCount ends the count of a query early.
var errStopCount = errors.New("stop counting")

// Scan gives every member id a page at a time. A set segment is one consistent read of its item. A keys segment is a
// paged Query of the index members_idx, which is eventually consistent: it waits until the settle time has passed
// since the last recorded change, so that the previous writer's last writes are in the index.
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

	err = s.settleIndex(ctx, name)
	if err != nil {
		return err
	}

	return s.queryIndex(ctx, name, false, func(items []map[string]types.AttributeValue, _ int32) error {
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

// settleIndex waits for what is left of the settle time after the last recorded change of the segment.
func (s *Store) settleIndex(ctx context.Context, name string) error {
	if s.settle <= 0 {
		return nil
	}

	item, err := s.getItem(ctx, metaKeyOf(name))
	if err != nil {
		return err
	}

	meta, err := decodeMeta(item)
	if err != nil {
		return err
	}

	if meta.UpdatedAt.IsZero() {
		return nil
	}

	now := clock.Now()

	until := meta.UpdatedAt.Add(s.settle)
	if !now.Before(until) {
		return nil
	}

	return s.wait(ctx, min(until.Sub(now), s.settle))
}

// queryIndex runs the paged Query of the index for the segment and hands each page (items, or only the count) to fn;
// fn returning an error stops the query.
func (s *Store) queryIndex(
	ctx context.Context, name string, countOnly bool,
	fn func(items []map[string]types.AttributeValue, count int32) error,
) error {
	var start map[string]types.AttributeValue

	for {
		in := &dynamodb.QueryInput{
			TableName: aws.String(s.table), IndexName: aws.String(dynamoproto.IndexMembers),
			KeyConditionExpression:    aws.String("#s = :seg"),
			ExpressionAttributeNames:  map[string]string{"#s": dynamoproto.AttrSeg},
			ExpressionAttributeValues: map[string]types.AttributeValue{":seg": str(dynamoproto.MetaPK(name))},
			ExclusiveStartKey:         start,
		}
		if countOnly {
			in.Select = types.SelectCount
		}

		out, err := s.api.Query(ctx, in)
		if err != nil {
			return fmt.Errorf("query the index: %w", err)
		}

		err = fn(out.Items, out.Count)
		if err != nil {
			return err
		}

		if len(out.LastEvaluatedKey) == 0 {
			return nil
		}

		start = out.LastEvaluatedKey
	}
}

// Count counts the members, and for a keys segment stops at limit (more is then true).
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

	err = s.queryIndex(ctx, name, true, func(_ []map[string]types.AttributeValue, count int32) error {
		total += int64(count)
		if limit > 0 && total >= int64(limit) {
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

func (s *Store) getChunk(ctx context.Context, name string, ids []string, present map[string]struct{}) error {
	keys := make([]map[string]types.AttributeValue, 0, len(ids))

	for _, id := range ids {
		partition, err := dynamoproto.MemberPK(name, id)
		if err != nil {
			return fmt.Errorf("member id: %w", err)
		}

		keys = append(keys, keyOf(partition, dynamoproto.SKMember))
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

		for _, item := range out.Responses[s.table] {
			if pk, ok := item[dynamoproto.AttrPK].(*types.AttributeValueMemberS); ok {
				if id, isMember := dynamoproto.IDOf(name, pk.Value); isMember {
					present[id] = struct{}{}
				}
			}
		}

		if len(out.UnprocessedKeys) == 0 {
			return nil
		}

		request = out.UnprocessedKeys

		err = s.wait(ctx, unprocessedDelay<<try)
		if err != nil {
			return fmt.Errorf("BatchGetItem: %w", err)
		}
	}

	return fmt.Errorf("BatchGetItem: %w", ErrUnprocessed)
}
