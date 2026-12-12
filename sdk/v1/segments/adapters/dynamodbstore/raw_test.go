package dynamodbstore_test

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
)

var errRawUnsupported = errors.New("not a state of a DynamoDB table")

// dynamoRaw is the shared suites' way to damage and read what the writer keeps, for a table. A "hash field" of a
// metadata key is an attribute of the metadata item (always written as a string, which is what a hand edit does); a
// plain key is the item with that partition key and the sort key "meta"; the lock key of the suites names its segment
// between braces.
type dynamoRaw struct {
	api   dynamodbstore.API
	table string
}

// text is the text of a string or number attribute.
func text(value types.AttributeValue) string {
	switch typed := value.(type) {
	case *types.AttributeValueMemberS:
		return typed.Value
	case *types.AttributeValueMemberN:
		return typed.Value
	}

	return ""
}

// segmentOf reads the name of the segment between the first braces of a key.
func segmentOf(key string) string {
	_, rest, _ := strings.Cut(key, "{")
	name, _, _ := strings.Cut(rest, "}")

	return name
}

func (r *dynamoRaw) HSet(ctx context.Context, key, field, value string) error {
	_, err := r.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(r.table), Key: map[string]types.AttributeValue{
			dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(segmentOf(key))},
			dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
		},
		UpdateExpression:          aws.String("SET #f = :v"),
		ExpressionAttributeNames:  map[string]string{"#f": field},
		ExpressionAttributeValues: map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value: value}},
	})
	if err != nil {
		return fmt.Errorf("raw hset: %w", err)
	}

	return nil
}

func (*dynamoRaw) Set(context.Context, string, string) error {
	return fmt.Errorf("raw set: %w", errRawUnsupported)
}

func (*dynamoRaw) Del(context.Context, string) error {
	return fmt.Errorf("raw del: %w", errRawUnsupported)
}

// Get reads the version attribute of the item at the key (the explicit version key of a snapshot segment).
func (r *dynamoRaw) Get(ctx context.Context, key string) (string, bool, error) {
	out, err := r.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.table), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: key},
			dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
		},
	})
	if err != nil {
		return "", false, fmt.Errorf("raw get: %w", err)
	}

	value, found := out.Item[dynamoproto.AttrVersion]

	return text(value), found, nil
}

// PTTL is the life that is left of the lock of the segment named in the key, by the clock of the writer: -2 for none.
func (r *dynamoRaw) PTTL(ctx context.Context, key string) (int64, error) {
	out, err := r.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(r.table), ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(segmentOf(key))},
			dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
		},
	})
	if err != nil {
		return 0, fmt.Errorf("raw pttl: %w", err)
	}

	exp, found := out.Item[dynamoproto.AttrLockExp]
	if !found {
		return -2, nil
	}

	var millis int64

	_, err = fmt.Sscan(text(exp), &millis)
	if err != nil {
		return 0, fmt.Errorf("raw pttl: %w", err)
	}

	return millis - clock.Now().UnixMilli(), nil
}

// PTTLs reads several lives. The expiry is judged by the one clock of the writer, so there is no server clock that
// could differ between two readings.
func (r *dynamoRaw) PTTLs(ctx context.Context, keys ...string) ([]int64, error) {
	out := make([]int64, len(keys))

	for i, key := range keys {
		millis, err := r.PTTL(ctx, key)
		if err != nil {
			return nil, err
		}

		out[i] = millis
	}

	return out, nil
}
