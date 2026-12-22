package dynamodbstore

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/segseam"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// Apply adds the batches (or removes them) while the lock holds the token. Before each batch it renews the life of the
// lock with one conditional update; when that fails, held is false and nothing more is written. changed counts the ids
// that really changed: for a set from one consistent read of the item before the write, for keys from a consistent
// BatchGetItem of the batch (only the missing ids are put, only the present ones deleted).
func (s *Store) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	name, err := refName(ref)
	if err != nil {
		return 0, false, err
	}

	if change.Token == "" {
		return 0, false, fmt.Errorf("%w: apply needs a token", store.ErrBadOptions)
	}

	if change.TTL <= 0 {
		return 0, false, fmt.Errorf("%w: the lock life must be positive", ErrBadOptions)
	}

	check := dynamoproto.CheckID
	if ref.Layout == store.LayoutKeys {
		check = dynamoproto.CheckIndexedID // the id is also the sort key of the index
	}

	for _, batch := range change.Batches {
		for _, id := range batch {
			err = check(id)
			if err != nil {
				return 0, false, fmt.Errorf("%w: member id: %w", store.ErrRefused, err)
			}
		}
	}

	err = s.precheck(ctx, name, ref.Layout, change)
	if err != nil {
		return 0, false, err
	}

	if len(change.Batches) == 0 { // nothing to write: the lock is still proven, so a lost lock is found out
		return s.proveLock(ctx, name, change)
	}

	var total int64

	for _, batch := range change.Batches {
		done, stillHeld, applyErr := s.applyBatch(ctx, name, ref.Layout, unique(batch), change.Remove, change)
		total += done

		if applyErr != nil || !stillHeld {
			return total, stillHeld, applyErr
		}
	}

	return total, true, nil
}

// proveLock renews the lock for a call that has nothing to write: held is false when the lock is not the token's.
func (s *Store) proveLock(ctx context.Context, name string, change *store.Change) (int64, bool, error) {
	held, err := s.extend(ctx, name, change.Token, change.TTL)

	return 0, held, err
}

// precheck refuses, before the first write of the call, an add to a set segment whose item would then be too large:
// the batches of one call are written one after the other, so a refusal at the last one would leave the first ones in.
func (s *Store) precheck(ctx context.Context, name string, layout store.Layout, change *store.Change) error {
	if layout == store.LayoutKeys || change.Remove {
		return nil
	}

	item, err := s.getItem(ctx, setKeyOf(name))
	if err != nil {
		return err
	}

	all := slices.Clone(idsOf(item))
	for _, batch := range change.Batches {
		all = append(all, batch...)
	}

	return checkSetSize(name, unique(all))
}

// unique drops the repeats of a batch: a request of DynamoDB may not name an item twice.
func unique(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))

	for _, id := range ids {
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}

			out = append(out, id)
		}
	}

	return out
}

func (s *Store) applyBatch(
	ctx context.Context, name string, layout store.Layout, ids []string, remove bool, change *store.Change,
) (int64, bool, error) {
	if layout == store.LayoutKeys {
		return s.applyKeys(ctx, name, ids, remove, change)
	}

	return s.applySet(ctx, name, ids, remove, change)
}

// Check refuses, before the writer's first write, a set segment whose final item would be too large: the members now,
// less the removes, plus the adds, sized by [dynamoproto.SetItemBytes] with the room that the item keeps for its other
// attributes. The keys layout has no such limit, but a member id over [dynamoproto.MaxIndexedIDBytes] is refused.
// The writer asks once for a whole call, so a list that does not fit writes nothing, and a list that fits only after
// its removes is accepted.
func (s *Store) Check(ctx context.Context, ref *store.Ref, adds, removes iter.Seq[string]) error {
	name, err := refName(ref)
	if err != nil {
		return err
	}

	// the keys layout has no size limit, but an id that the index cannot hold is refused before a write
	if ref.Layout == store.LayoutKeys {
		if adds == nil {
			return nil
		}

		for id := range adds {
			idErr := dynamoproto.CheckIndexedID(id)
			if idErr != nil {
				return fmt.Errorf("%w: member id: %w", store.ErrRefused, idErr)
			}
		}

		return nil
	}

	item, err := s.getItem(ctx, setKeyOf(name))
	if err != nil {
		return err
	}

	final := make(map[string]struct{})

	for _, id := range idsOf(item) {
		final[id] = struct{}{}
	}

	if removes != nil {
		for id := range removes {
			delete(final, id)
		}
	}

	if adds != nil {
		for id := range adds {
			final[id] = struct{}{}
		}
	}

	return checkSetSize(name, slices.Collect(maps.Keys(final)))
}

// applySet changes the item of the set in ONE transaction of two items: the metadata item, updated only while the
// token holds a live lock (which also pushes the life of the lock), and the item of the set. The lock is checked in the
// same atomic step as the write. An add that would make the item too large is refused before it is written. held is
// false when the lock was not the token's: nothing was written.
func (s *Store) applySet(
	ctx context.Context, name string, ids []string, remove bool, change *store.Change,
) (int64, bool, error) {
	item, err := s.getItem(ctx, setKeyOf(name))
	if err != nil {
		return 0, true, err
	}

	old := idsOf(item)
	have := make(map[string]struct{}, len(old))

	for _, id := range old {
		have[id] = struct{}{}
	}

	todo := make([]string, 0, len(ids))

	for _, id := range ids {
		if _, is := have[id]; is == remove {
			todo = append(todo, id)
		}
	}

	lease := &store.Lease{Ref: &store.Ref{Name: name}, Token: change.Token, TTL: change.TTL}

	if len(todo) == 0 { // nothing to write: the lock is still proven, so a lost lock is found out
		held, renewErr := s.extend(ctx, name, lease.Token, lease.TTL)

		return 0, held, renewErr
	}

	expr := "ADD #i :ids"

	if remove {
		expr = "DELETE #i :ids"
	} else {
		err = checkSetSize(name, slices.Concat(old, todo))
		if err != nil {
			return 0, true, err
		}
	}

	err = s.transact(ctx, name, lease, types.TransactWriteItem{Update: &types.Update{
		TableName: aws.String(s.table), Key: setKeyOf(name), UpdateExpression: aws.String(expr),
		ExpressionAttributeNames: map[string]string{"#i": dynamoproto.AttrIDs},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":ids": &types.AttributeValueMemberSS{Value: todo},
		},
	}})

	switch {
	case err == nil:
		return int64(len(todo)), true, nil
	case canceledCondition(err):
		return 0, false, nil
	}

	mapped := mapSize(err)
	if errors.Is(mapped, dynamoproto.ErrSetTooLarge) { // cancelled for the size: nothing was written
		return 0, true, fmt.Errorf("TransactWriteItems set: %w: %w", store.ErrRefused, mapped)
	}

	return 0, true, fmt.Errorf("TransactWriteItems set: %w", mapped)
}

// checkSetSize refuses a member list that does not fit in the item, with room for the attributes that are not counted.
func checkSetSize(name string, ids []string) error {
	size := dynamoproto.SetItemBytes(name, ids)
	if size > dynamoproto.MaxItemBytes-itemHeadroom {
		return tooLarge(len(ids), size)
	}

	return nil
}

func tooLarge(members, size int) error {
	return fmt.Errorf("%w: %w: %d members, about %d bytes of %d: use the keys layout",
		store.ErrRefused, dynamoproto.ErrSetTooLarge, members, size, dynamoproto.MaxItemBytes)
}

// applyKeys puts the missing member items, or deletes the present ones, 25 to a BatchWriteItem. BatchWriteItem takes
// no condition, so the lock is renewed by a conditional update right before EVERY request (each chunk of 25): a lock
// that was lost stops the call before the next chunk is sent, and the writes that can still land after the loss are
// those of the one request in flight. The price is one small update per 25 writes (1 write unit on the metadata
// item against 25 for the chunk); the consistent reads before the writes need no renewal of their own.
func (s *Store) applyKeys(
	ctx context.Context, name string, ids []string, remove bool, change *store.Change,
) (int64, bool, error) {
	present, err := s.existing(ctx, name, ids)
	if err != nil {
		return 0, true, err
	}

	requests := make([]types.WriteRequest, 0, len(ids))
	segPK := dynamoproto.MetaPK(name) // built once: the segment part of the key of every member item
	prefix := segPK + "#"
	segAttr := str(segPK)

	for _, id := range ids {
		if _, is := present[id]; is != remove {
			continue
		}

		keyErr := dynamoproto.CheckID(id)
		if keyErr != nil {
			return 0, true, fmt.Errorf("member id: %w", keyErr)
		}

		partition := prefix + id

		if remove {
			requests = append(requests, types.WriteRequest{
				DeleteRequest: &types.DeleteRequest{Key: keyOf(partition, dynamoproto.SKMember)},
			})

			continue
		}

		item := keyOf(partition, dynamoproto.SKMember)
		item[dynamoproto.AttrSeg] = segAttr
		item[dynamoproto.AttrMID] = str(id)
		requests = append(requests, types.WriteRequest{PutRequest: &types.PutRequest{Item: item}})
	}

	if len(requests) == 0 { // nothing to write: the lock is still proven, so a lost lock is found out
		return s.proveLock(ctx, name, change)
	}

	var done int64

	for chunk := range slices.Chunk(requests, batchWriteLimit) {
		written, held, writeErr := s.writeChunk(ctx, name, chunk, change)
		done += written

		if writeErr != nil || !held {
			return done, held, writeErr
		}
	}

	return done, true, nil
}

// writeChunk sends one BatchWriteItem and asks again for what it left unprocessed, a bounded number of times, with a
// growing pause: items are never dropped silently. BatchWriteItem takes no condition, so the lock is renewed strictly
// right before EVERY request, the first and each resend (the pauses between resends can outlast the life of a short
// lock): a lock that is not the token's any more stops the chunk with held false, and what can still land after a loss
// is the one request in flight. It returns the count confirmed written by DynamoDB before stopping.
func (s *Store) writeChunk(
	ctx context.Context, name string, requests []types.WriteRequest, change *store.Change,
) (int64, bool, error) {
	request := map[string][]types.WriteRequest{s.table: requests}

	var written int64

	for try := range maxUnprocessedTries {
		held, err := s.extend(ctx, name, change.Token, change.TTL)
		if err != nil || !held {
			return written, false, err
		}

		out, err := s.api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: request})
		if err != nil {
			return written, true, fmt.Errorf("BatchWriteItem: %w", err)
		}

		written += int64(max(len(request[s.table])-len(out.UnprocessedItems[s.table]), 0))

		if len(out.UnprocessedItems) == 0 {
			return written, true, nil
		}

		request = out.UnprocessedItems

		if try == maxUnprocessedTries-1 {
			break // the last try: no pause before the error
		}

		err = segseam.Wait(ctx, unprocessedDelay<<try)
		if err != nil {
			return written, true, fmt.Errorf("BatchWriteItem: %w", err)
		}
	}

	return written, true, fmt.Errorf("BatchWriteItem: %w", ErrUnprocessed)
}

// Replace makes the members exactly the ids of a set segment in ONE transaction: the new set item and the guard of
// the lock (the metadata item is updated only while the token holds a live lock). So a reader sees the old list or the
// new one, and a swap never takes a lock. The lock stays with the token. The list is checked (empty, too large)
// before anything is written.
func (s *Store) Replace(ctx context.Context, ref *store.Ref, rep *store.Replacement) (int64, error) {
	name, err := refName(ref)
	if err != nil {
		return 0, err
	}

	if rep.Token == "" || rep.TTL <= 0 {
		return 0, fmt.Errorf("%w: replace needs a token and the life of its lock", store.ErrBadOptions)
	}

	if ref.Layout == store.LayoutKeys {
		return 0, store.ErrUnsupported
	}

	ids := make([]string, 0)
	seen := make(map[string]struct{})
	size := dynamoproto.SetItemBytes(name, nil)

	for id := range rep.IDs {
		err = dynamoproto.CheckID(id)
		if err != nil {
			return 0, fmt.Errorf("member id: %w", err)
		}

		if _, dup := seen[id]; dup {
			continue
		}

		seen[id] = struct{}{}
		ids = append(ids, id)

		size += len(id)
		if size > dynamoproto.MaxItemBytes-itemHeadroom {
			return 0, tooLarge(len(ids), size)
		}
	}

	if len(ids) == 0 && !rep.AllowEmpty {
		return 0, ErrEmptyReplacement
	}

	return 1, s.swap(ctx, name, rep, ids)
}

func (s *Store) swap(ctx context.Context, name string, rep *store.Replacement, ids []string) error {
	data := types.TransactWriteItem{Put: &types.Put{
		TableName: aws.String(s.table),
		Item: map[string]types.AttributeValue{
			dynamoproto.AttrPK: str(dynamoproto.MetaPK(name)), dynamoproto.AttrSK: str(dynamoproto.SKSet),
			dynamoproto.AttrIDs: &types.AttributeValueMemberSS{Value: ids},
		},
	}}

	if len(ids) == 0 {
		data = types.TransactWriteItem{Delete: &types.Delete{TableName: aws.String(s.table), Key: setKeyOf(name)}}
	}

	// the guard: the metadata item is updated only while the token holds a live lock, in the same transaction; the lock
	// stays with the token (the writer records the change under it and releases it)
	err := s.transact(ctx, name, &store.Lease{Token: rep.Token, TTL: rep.TTL}, data)

	switch {
	case err == nil:
		return nil
	case canceledCondition(err):
		return fmt.Errorf("TransactWriteItems: %w: %w", store.ErrLockNotHeld, ErrLockHeld)
	}

	mapped := mapSize(err)
	if errors.Is(mapped, dynamoproto.ErrSetTooLarge) {
		return fmt.Errorf("TransactWriteItems: %w: %w", store.ErrRefused, mapped) // nothing was written
	}

	return fmt.Errorf("TransactWriteItems: %w: %w", store.ErrMaybeChanged, err)
}
