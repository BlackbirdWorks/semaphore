package dynamodbstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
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
		if errors.Is(err, store.ErrUnsupportedFormat) {
			return store.Meta{
				Format: meta.Format, FormatUnsupported: meta.FormatUnsupported, Pending: meta.Pending,
			}, true, err
		}

		return store.Meta{}, false, err
	}

	return store.Meta{
		UpdatedAt: meta.UpdatedAt, Layout: store.Layout(meta.Layout), Mode: store.Mode(meta.Mode),
		Pending: meta.Pending, Epoch: meta.Epoch,
		Version: meta.Version, Members: meta.Members, HasMembers: meta.HasMembers,
		Format: meta.Format, FormatUnsupported: meta.FormatUnsupported,
		Normalize: meta.Normalize, MaxIDBytes: meta.MaxIDBytes, HasMaxIDBytes: meta.HasMaxIDBytes,
		Writer: meta.Writer,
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

// Announce writes a value to the version key that the relays watch, in one transaction with the guard of the lock: the
// metadata item is updated while the token holds a live lock, and the version item is written in the same step.
func (s *Store) Announce(ctx context.Context, lease *store.Lease, key, value string) error {
	name, err := leaseName(lease)
	if err != nil {
		return err
	}

	err = s.transact(ctx, name, lease, types.TransactWriteItem{Update: &types.Update{
		TableName: aws.String(s.table), Key: keyOf(key, dynamoproto.SKMeta),
		UpdateExpression:          aws.String("SET #v = :v"),
		ExpressionAttributeNames:  map[string]string{"#v": dynamoproto.AttrVersion},
		ExpressionAttributeValues: map[string]types.AttributeValue{":v": str(value)},
	}})
	if canceledCondition(err) {
		return notHeld("TransactWriteItems announce")
	}

	if err != nil {
		return fmt.Errorf("TransactWriteItems announce: %w", err)
	}

	return nil
}

// withLock adds the condition and the values of a live lock of the lease to the request of an update on the metadata
// item; cond is an extra condition ("" for none), joined by AND.
func withLock(update *dynamodb.UpdateItemInput, lease *store.Lease, cond string) {
	if update.ExpressionAttributeNames == nil {
		update.ExpressionAttributeNames = map[string]string{}
	}

	if update.ExpressionAttributeValues == nil {
		update.ExpressionAttributeValues = map[string]types.AttributeValue{}
	}

	maps.Copy(update.ExpressionAttributeNames, lockNames())
	maps.Copy(update.ExpressionAttributeValues, lockValues(lease.Token, nowMillis(), 0))

	expr := condMine
	if cond != "" {
		expr += " AND " + cond
	}

	update.ConditionExpression = aws.String(expr)
}

// SetPending marks that a change is under way and returns the mark it replaced, in one request with the condition of
// a live lock.
func (s *Store) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	name, err := leaseName(lease)
	if err != nil {
		return "", err
	}

	_, err = nameOfMetaKey(key)
	if err != nil {
		return "", err
	}

	update := &dynamodb.UpdateItemInput{
		TableName:                aws.String(s.table),
		Key:                      metaKeyOf(name),
		UpdateExpression:         aws.String("SET #p = :id"),
		ExpressionAttributeNames: map[string]string{"#p": dynamoproto.AttrPending, "#f": dynamoproto.AttrFormat},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":id": str(id), ":f1": num(dynamoproto.MetaFormat),
		},
		ReturnValues: types.ReturnValueUpdatedOld,
	}
	withLock(update, lease, "(attribute_not_exists(#f) OR #f = :f1)")

	out, err := s.api.UpdateItem(ctx, update)
	if failedCondition(err) {
		return "", s.metaConditionErr(ctx, name, "UpdateItem pending")
	}

	if err != nil {
		return "", fmt.Errorf("UpdateItem pending: %w", err)
	}

	if old, ok := out.Attributes[dynamoproto.AttrPending].(*types.AttributeValueMemberS); ok {
		return old.Value, nil
	}

	return "", nil
}

// ClearPending removes the pending mark if, and only if, it holds the id and the token holds a live lock. A refused
// condition is told apart: a lock that is not the token's is [store.ErrLockNotHeld]; a mark that is another id is no
// error (nothing to clear).
func (s *Store) ClearPending(ctx context.Context, lease *store.Lease, key, id string) error {
	name, err := leaseName(lease)
	if err != nil {
		return err
	}

	_, err = nameOfMetaKey(key)
	if err != nil {
		return err
	}

	update := &dynamodb.UpdateItemInput{
		TableName: aws.String(s.table), Key: metaKeyOf(name), UpdateExpression: aws.String("REMOVE #p"),
		ExpressionAttributeNames:  map[string]string{"#p": dynamoproto.AttrPending},
		ExpressionAttributeValues: map[string]types.AttributeValue{":id": str(id)},
	}
	withLock(update, lease, "#p = :id")

	_, err = s.api.UpdateItem(ctx, update)
	if failedCondition(err) {
		return s.probe(ctx, name, lease, "UpdateItem clear pending")
	}

	if err != nil {
		return fmt.Errorf("UpdateItem clear pending: %w", err)
	}

	return nil
}

// probe tells, after a condition that joined the lock with another test failed, whether the lock was the part that
// failed: nil when the token holds a live lock (the other test failed), else [store.ErrLockNotHeld]. It pushes the life
// of the lock forward, which only a live holder can do.
func (s *Store) probe(ctx context.Context, name string, lease *store.Lease, what string) error {
	held, err := s.extend(ctx, name, lease.Token, lease.TTL)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}

	if !held {
		return notHeld(what)
	}

	return nil
}

// WriteMeta records a change in one request: the version grows by one (ADD, so that two writers never lose a count) and
// the other fields are set; the new version is returned. The request carries the condition of a live lock.
func (s *Store) WriteMeta(ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite) (int64, error) {
	name, err := leaseName(lease)
	if err != nil {
		return 0, err
	}

	_, err = nameOfMetaKey(key)
	if err != nil {
		return 0, err
	}

	members, known, err := s.membersOf(ctx, meta)
	if err != nil {
		return 0, err
	}

	version, err := s.sendMeta(ctx, lease, name, meta, members, known, 0)
	if err == nil || !isValidation(err) {
		return version, err
	}

	return s.repairMeta(ctx, lease, name, meta, members, known)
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
// lock (meta.VersionOnly) raises the version and sets the time; the layout, mode, count, format and writer hints are
// the new holder's, and a layout and mode that are missing are set (if_not_exists), so that the record always decodes.
func metaUpdate(meta *store.MetaWrite, members int64, known bool, next int64) *dynamodb.UpdateItemInput {
	names := map[string]string{
		"#v": dynamoproto.AttrVersion, "#u": dynamoproto.AttrUpdatedAt, "#f": dynamoproto.AttrFormat,
	}
	values := map[string]types.AttributeValue{
		":u": num(meta.UpdatedAt.UTC().UnixMilli()), ":f1": num(dynamoproto.MetaFormat),
	}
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

	if meta.Epoch != "" {
		// set only when the item has none, in the same request: writers that create the item at once end with one
		names["#ep"] = dynamoproto.AttrEpoch // not #e: the condition of the lock names its expiry so
		values[":ep"] = str(meta.Epoch)

		sets = append(sets, "#ep = if_not_exists(#ep, :ep)")
	}

	names["#l"], names["#m"] = dynamoproto.AttrLayout, dynamoproto.AttrMode
	values[":l"], values[":m"] = str(string(meta.Layout)), str(string(meta.Mode))

	if meta.VersionOnly {
		// the layout and mode of the holder stay; a record that has none yet gets the writer's
		sets = append(sets, "#l = if_not_exists(#l, :l)", "#m = if_not_exists(#m, :m)")
	} else {
		names["#n"] = dynamoproto.AttrMembers

		sets = append(sets, "#l = :l", "#m = :m")
		sets = addWriterHints(sets, names, values, meta)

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
	}

	expr := "SET " + strings.Join(sets, ", ") + add
	if len(removes) > 0 {
		expr += " REMOVE " + strings.Join(removes, ", ")
	}

	update.UpdateExpression = aws.String(expr)

	return update
}

func addWriterHints(
	sets []string, names map[string]string, values map[string]types.AttributeValue, meta *store.MetaWrite,
) []string {
	if meta.Format > 0 {
		values[":f"] = num(int64(meta.Format))

		sets = append(sets, "#f = :f")
	}

	if meta.Normalize != "" {
		names["#nm"] = dynamoproto.AttrNormalize
		values[":nm"] = str(meta.Normalize)

		sets = append(sets, "#nm = :nm")
	}

	if meta.MaxIDBytes > 0 {
		names["#mx"] = dynamoproto.AttrMaxIDBytes
		values[":mx"] = num(int64(meta.MaxIDBytes))

		sets = append(sets, "#mx = :mx")
	}

	if meta.Writer != "" {
		names["#w"] = dynamoproto.AttrWriter
		values[":w"] = str(meta.Writer)

		sets = append(sets, "#w = :w")
	}

	return sets
}

func (s *Store) sendMeta(
	ctx context.Context, lease *store.Lease, name string, meta *store.MetaWrite, members int64, known bool, next int64,
) (int64, error) {
	update := metaUpdate(meta, members, known, next)
	update.TableName, update.Key = aws.String(s.table), metaKeyOf(name)

	cond := "(attribute_not_exists(#f) OR #f = :f1)"
	if meta.ClearPending != "" {
		cond += " AND #p = :cp"
	}

	withLock(update, lease, cond)

	out, err := s.api.UpdateItem(ctx, update)
	if err != nil && failedCondition(err) && meta.ClearPending != "" {
		// the mark is not the one that this write ends (a newer one stays): write again without ending it, still under
		// the condition of the lock and format, which then decides
		again := *meta
		again.ClearPending = ""

		return s.sendMeta(ctx, lease, name, &again, members, known, next)
	}

	if err != nil && failedCondition(err) {
		return 0, s.metaConditionErr(ctx, name, "UpdateItem meta")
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

func (s *Store) metaConditionErr(ctx context.Context, name, what string) error {
	item, err := s.getItem(ctx, metaKeyOf(name))
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}

	_, decodeErr := decodeMeta(item)
	if errors.Is(decodeErr, store.ErrUnsupportedFormat) {
		return fmt.Errorf("%s: %w", what, decodeErr)
	}

	return notHeld(what)
}

// repairMeta writes the record again when the version attribute is of the wrong kind (a string from a hand edit): the
// version restarts from what a reading of it gives, plus one; a text of more than 15 digits counts as zero, as for the
// other stores. The writer holds the lock, so nobody else raises it.
func (s *Store) repairMeta(
	ctx context.Context, lease *store.Lease, name string, meta *store.MetaWrite, members int64, known bool,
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

	return s.sendMeta(ctx, lease, name, meta, members, known, old+1)
}

// Concurrency implements [store.Store]: one batch at a time by default. Two batches of one call can both read a member
// as absent before either writes, and DynamoDB cancels transactions that touch the same item, so the counts and the
// writes of a call are only right when the batches run one after the other; [segments.WithConcurrency] raises it.
func (*Store) Concurrency() int { return 1 }
