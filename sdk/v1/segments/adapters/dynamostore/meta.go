package dynamostore

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const maxVersionDigits = 15

// getItem reads an item with a consistent read; nil for none.
func (s *Store) getItem(
	ctx context.Context, key map[string]types.AttributeValue,
) (map[string]types.AttributeValue, error) {
	out, err := s.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(s.table), Key: key, ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("GetItem: %w", err)
	}

	return out.Item, nil
}

// Meta reads the record of a change. A lock or a pending mark alone is no record.
func (s *Store) Meta(ctx context.Context, key string) (store.Meta, bool, error) {
	name, err := nameOfMetaKey(key)
	if err != nil {
		return store.Meta{}, false, err
	}

	item, err := s.getItem(ctx, metaKeyOf(name))
	if err != nil {
		return store.Meta{}, false, err
	}

	meta, err := decodeMeta(item)
	if err != nil {
		return store.Meta{}, false, err
	}

	return store.Meta{
		UpdatedAt: meta.UpdatedAt, Layout: store.Layout(meta.Layout), Mode: meta.Mode, Pending: meta.Pending,
		Version: meta.Version, Members: meta.Members, HasMembers: meta.HasMembers,
	}, meta.HasVersion(), nil
}

// Value reads the version key: the attribute version of the item at that partition key, text of a string or a number.
func (s *Store) Value(ctx context.Context, key string) (string, bool, error) {
	item, err := s.getItem(ctx, keyOf(key, dynamoproto.SKMeta))
	if err != nil {
		return "", false, err
	}

	switch typed := item[dynamoproto.AttrVersion].(type) {
	case *types.AttributeValueMemberS:
		return typed.Value, true, nil
	case *types.AttributeValueMemberN:
		return typed.Value, true, nil
	}

	return "", false, nil
}

// Announce writes a value to the version key that the relays watch.
func (s *Store) Announce(ctx context.Context, key, value string) error {
	_, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: keyOf(key, dynamoproto.SKMeta),
		UpdateExpression:          aws.String("SET #v = :v"),
		ExpressionAttributeNames:  map[string]string{"#v": dynamoproto.AttrVersion},
		ExpressionAttributeValues: map[string]types.AttributeValue{":v": str(value)},
	})
	if err != nil {
		return fmt.Errorf("UpdateItem announce: %w", err)
	}

	return nil
}

// SetPending marks that a change is under way and returns the mark it replaced.
func (s *Store) SetPending(ctx context.Context, key, id string) (string, error) {
	name, err := nameOfMetaKey(key)
	if err != nil {
		return "", err
	}

	out, err := s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name),
		UpdateExpression:          aws.String("SET #p = :id"),
		ExpressionAttributeNames:  map[string]string{"#p": dynamoproto.AttrPending},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": str(id)},
		ReturnValues:              types.ReturnValueUpdatedOld,
	})
	if err != nil {
		return "", fmt.Errorf("UpdateItem pending: %w", err)
	}

	if old, ok := out.Attributes[dynamoproto.AttrPending].(*types.AttributeValueMemberS); ok {
		return old.Value, nil
	}

	return "", nil
}

// ClearPending removes the pending mark if, and only if, it holds the id.
func (s *Store) ClearPending(ctx context.Context, key, id string) error {
	name, err := nameOfMetaKey(key)
	if err != nil {
		return err
	}

	_, err = s.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name),
		ConditionExpression: aws.String("#p = :id"), UpdateExpression: aws.String("REMOVE #p"),
		ExpressionAttributeNames:  map[string]string{"#p": dynamoproto.AttrPending},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": str(id)},
	})
	if err != nil && !failedCondition(err) {
		return fmt.Errorf("UpdateItem clear pending: %w", err)
	}

	return nil
}

// WriteMeta records a change in one request: the version grows by one (ADD, so that two writers never lose a count) and
// the other fields are set; the new version is returned.
func (s *Store) WriteMeta(ctx context.Context, key string, meta *store.MetaWrite) (int64, error) {
	name, err := nameOfMetaKey(key)
	if err != nil {
		return 0, err
	}

	members, known, err := s.membersOf(ctx, meta)
	if err != nil {
		return 0, err
	}

	version, err := s.sendMeta(ctx, name, meta, members, known, 0)
	if err == nil || !isValidation(err) {
		return version, err
	}

	return s.repairMeta(ctx, name, meta, members, known)
}

// membersOf is the count that the record holds: of the set that the store counts in the same step, else the one given.
func (s *Store) membersOf(ctx context.Context, meta *store.MetaWrite) (int64, bool, error) {
	if meta.CountSet == nil || meta.VersionOnly {
		return meta.Members, meta.HasMembers, nil
	}

	name, err := refName(meta.CountSet)
	if err != nil {
		return 0, false, err
	}

	item, err := s.getItem(ctx, setKeyOf(name))
	if err != nil {
		return 0, false, err
	}

	return int64(len(idsOf(item))), true, nil
}

// metaUpdate builds the update of a record. next is the version to set, or zero to add one. A writer that lost the
// lock (meta.VersionOnly) raises the version and sets the time; the layout, mode and count are the new holder's, and a
// layout and mode that are missing are set (if_not_exists), so that the record always decodes.
func metaUpdate(meta *store.MetaWrite, members int64, known bool, next int64) *dynamodb.UpdateItemInput {
	names := map[string]string{"#v": dynamoproto.AttrVersion, "#u": dynamoproto.AttrUpdatedAt}
	values := map[string]types.AttributeValue{":u": num(meta.UpdatedAt.UTC().UnixMilli())}
	sets := []string{"#u = :u"}
	removes := []string{}
	add := ""

	if next > 0 {
		sets = append(sets, "#v = :next")
		values[":next"] = num(next)
	} else {
		add = " ADD #v :one"
		values[":one"] = num(1)
	}

	names["#l"], names["#m"] = dynamoproto.AttrLayout, dynamoproto.AttrMode
	values[":l"], values[":m"] = str(string(meta.Layout)), str(meta.Mode)

	if meta.VersionOnly {
		// the layout and mode of the holder stay; a record that has none yet gets the writer's
		sets = append(sets, "#l = if_not_exists(#l, :l)", "#m = if_not_exists(#m, :m)")
	} else {
		names["#n"] = dynamoproto.AttrMembers

		sets = append(sets, "#l = :l", "#m = :m")

		if known {
			values[":n"] = num(members)

			sets = append(sets, "#n = :n")
		} else {
			removes = append(removes, "#n")
		}
	}

	update := &dynamodb.UpdateItemInput{
		ExpressionAttributeNames: names, ExpressionAttributeValues: values, ReturnValues: types.ReturnValueUpdatedNew,
	}

	if meta.ClearPending != "" {
		names["#p"] = dynamoproto.AttrPending

		removes = append(removes, "#p")
		values[":cp"] = str(meta.ClearPending)
		update.ConditionExpression = aws.String("#p = :cp")
	}

	expr := "SET " + strings.Join(sets, ", ") + add
	if len(removes) > 0 {
		expr += " REMOVE " + strings.Join(removes, ", ")
	}

	update.UpdateExpression = aws.String(expr)

	return update
}

func (s *Store) sendMeta(
	ctx context.Context, name string, meta *store.MetaWrite, members int64, known bool, next int64,
) (int64, error) {
	update := metaUpdate(meta, members, known, next)
	update.TableName, update.Key = aws.String(s.table), metaKeyOf(name)

	out, err := s.api.UpdateItem(ctx, update)
	if err != nil && failedCondition(err) {
		again := *meta
		again.ClearPending = ""

		return s.sendMeta(ctx, name, &again, members, known, next)
	}

	if err != nil {
		return 0, fmt.Errorf("UpdateItem meta: %w", err)
	}

	version, ok := out.Attributes[dynamoproto.AttrVersion].(*types.AttributeValueMemberN)
	if !ok {
		return 0, fmt.Errorf("UpdateItem meta: %w: no version in the answer", dynamoproto.ErrBadMeta)
	}

	got, err := strconv.ParseInt(version.Value, numberBase, numberBits)
	if err != nil {
		return 0, fmt.Errorf("UpdateItem meta: %w: %w", dynamoproto.ErrBadMeta, err)
	}

	return got, nil
}

// repairMeta writes the record again when the version attribute is of the wrong kind (a string from a hand edit): the
// version restarts from what a reading of it gives, plus one; a text of more than 15 digits counts as zero, as for the
// other stores. The writer holds the lock, so nobody else raises it.
func (s *Store) repairMeta(
	ctx context.Context, name string, meta *store.MetaWrite, members int64, known bool,
) (int64, error) {
	item, err := s.getItem(ctx, metaKeyOf(name))
	if err != nil {
		return 0, err
	}

	var old int64

	if text, ok := item[dynamoproto.AttrVersion].(*types.AttributeValueMemberS); ok {
		digits := strings.TrimSpace(text.Value)

		parsed, parseErr := strconv.ParseInt(digits, numberBase, numberBits)
		if parseErr == nil && parsed > 0 && len(digits) <= maxVersionDigits {
			old = parsed
		}
	}

	return s.sendMeta(ctx, name, meta, members, known, old+1)
}
