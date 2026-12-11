package dynamostore

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The lock lives in the metadata item of the segment: lockOwner and lockExp (Unix milliseconds). It is free when it
// has no owner or when lockExp is before the time of the write that takes it, decided in the condition of that write
// with the clock of the writer (DynamoDB offers no server time in a condition); the TTL of the table is never used.
const (
	condFreeOrMine = "attribute_not_exists(#o) OR #e < :now OR #o = :me"
	condMine       = "#o = :me AND #e >= :now"
	updateTake     = "SET #o = :me, #e = :exp"
	updateRelease  = "REMOVE #o, #e"
)

func lockNames() map[string]string {
	return map[string]string{"#o": dynamoproto.AttrLockOwner, "#e": dynamoproto.AttrLockExp}
}

func nowMillis() int64 { return clock.Now().UnixMilli() }

// lockValues are the values of a condition on the lock; exp is zero for a request that sets none.
func lockValues(token string, now int64, ttl time.Duration) map[string]types.AttributeValue {
	values := map[string]types.AttributeValue{":me": str(token), ":now": num(now)}
	if ttl > 0 {
		values[":exp"] = num(now + ttl.Milliseconds())
	}

	return values
}

// Lock takes the lock of the segment for the token: one conditional update. A lock that holds the token is answered
// true and pushed forward, for a request that the SDK sent again after its reply was lost (the retryer of the caller
// resends an UpdateItem); the writer renews with [Store.Renew], which does not take a lock that has ended.
func (s *Store) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	name, err := refName(ref)
	if err != nil {
		return false, err
	}

	_, err = s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name),
		ConditionExpression: aws.String(condFreeOrMine), UpdateExpression: aws.String(updateTake),
		ExpressionAttributeNames:  lockNames(),
		ExpressionAttributeValues: lockValues(token, nowMillis(), ttl),
	})

	return answer(err, "UpdateItem lock")
}

// Renew pushes the life of the lock forward only when the token holds it and it has not expired by the clock of the
// writer (condMine): a lock that ended is not taken again, even when no one else took it.
func (s *Store) Renew(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) error {
	name, err := refName(ref)
	if err != nil {
		return err
	}

	held, err := s.extend(ctx, name, token, ttl)
	if err != nil {
		return err
	}

	if !held {
		return fmt.Errorf("renew the lock: %w", store.ErrLockNotHeld)
	}

	return nil
}

// condBare is the condition of the delete of a metadata item that holds nothing: no owner (a new owner has not taken
// the lock since it was released), no version and no pending mark.
const condBare = "attribute_not_exists(#o) AND attribute_not_exists(#v) AND attribute_not_exists(#p)"

// Unlock releases the lock if, and only if, it holds the token. The lock lives in the metadata item, which a first Lock
// creates; when the release leaves an item with nothing but its keys (a call that was refused or changed nothing on
// a segment that has no record), the item is deleted, so that such a call leaves the table as it found it. The delete
// is conditional on the item still being bare (no owner, version or pending mark), so it never removes a record or the
// lock of a writer that came in after the release.
func (s *Store) Unlock(ctx context.Context, ref *store.Ref, token string) error {
	name, err := refName(ref)
	if err != nil {
		return err
	}

	out, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name),
		ConditionExpression: aws.String("#o = :me"), UpdateExpression: aws.String(updateRelease),
		ExpressionAttributeNames:  lockNames(),
		ExpressionAttributeValues: map[string]types.AttributeValue{":me": str(token)},
		ReturnValues:              types.ReturnValueAllNew,
	})
	if failedCondition(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("UpdateItem unlock: %w", err)
	}

	if len(out.Attributes) > len(metaKeyOf(name)) {
		return nil // the item holds a record or a mark
	}

	_, err = s.api.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name), ConditionExpression: aws.String(condBare),
		ExpressionAttributeNames: map[string]string{
			"#o": dynamoproto.AttrLockOwner, "#v": dynamoproto.AttrVersion, "#p": dynamoproto.AttrPending,
		},
	})
	if err != nil && !failedCondition(err) {
		return fmt.Errorf("DeleteItem unlock: %w", err)
	}

	return nil
}

// extend pushes the life of the lock forward, when the token still holds it and it has not expired: false when not.
func (s *Store) extend(ctx context.Context, name, token string, ttl time.Duration) (bool, error) {
	_, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name),
		ConditionExpression: aws.String(condMine), UpdateExpression: aws.String("SET #e = :exp"),
		ExpressionAttributeNames:  lockNames(),
		ExpressionAttributeValues: lockValues(token, nowMillis(), ttl),
	})

	return answer(err, "UpdateItem renew")
}

// guardItem is the first item of a transaction that writes anything else of a segment: the metadata item, updated only
// while the token holds a live lock (condMine), with the life of the lock pushed to its full length. The write that
// follows in the transaction lands only if this one holds, in the same atomic step. It is an update, not a
// ConditionCheck, so the IAM list stays as it is.
func guardItem(table, name string, lease *store.Lease) types.TransactWriteItem {
	return types.TransactWriteItem{Update: &types.Update{
		TableName: aws.String(table), Key: metaKeyOf(name),
		ConditionExpression: aws.String(condMine), UpdateExpression: aws.String("SET #e = :exp"),
		ExpressionAttributeNames:  lockNames(),
		ExpressionAttributeValues: lockValues(lease.Token, nowMillis(), lease.TTL),
	}}
}

// leaseName checks a lease and gives the name of its segment.
func leaseName(lease *store.Lease) (string, error) {
	err := lease.Check()
	if err != nil {
		return "", fmt.Errorf("check the lease: %w", err)
	}

	return refName(lease.Ref)
}

// notHeld is the refusal of a guarded write.
func notHeld(what string) error {
	return fmt.Errorf("%s: %w: %w", what, store.ErrLockNotHeld, ErrLockHeld)
}

// answer turns the result of a conditional request into held.
func answer(err error, what string) (bool, error) {
	switch {
	case err == nil:
		return true, nil
	case failedCondition(err):
		return false, nil
	}

	return false, fmt.Errorf("%s: %w", what, err)
}
