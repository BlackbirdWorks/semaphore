package segment

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
)

// dynamoConnectionName names the connection in the factory: the command has one.
const dynamoConnectionName = "segments"

// dynamoPlain keeps the fingerprint of a source in the item of the segment that the table reserves for it.
type dynamoPlain struct {
	api   dynamodbstore.API
	table string
}

// dynamoBackend connects to a dynamodb connection of the bootstrap file. The client is the one that the connection
// factory of the relay builds for the connection (region, endpoint, credentials, timeouts, retry, request limit and
// client spans), and the SDK adapter takes it as the caller's.
func dynamoBackend(
	ctx context.Context, conn *bootstrap.Connection, secrets bootstrap.LoadOptions, options []connection.Option,
) (*Backend, error) {
	spec, _, err := storebuild.ConnectionSpec(*conn, secrets)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	factory := connection.New(options...)

	err = factory.Set(dynamoConnectionName, spec)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	client, err := factory.DynamoDB(ctx, dynamoConnectionName)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	table := conn.Cloud.DynamoDB().Table
	if table == "" {
		table = dynamokey.DefaultTable
	}

	return NewDynamoBackend(client, table)
}

// NewDynamoBackend is the backend of a table, read and written with the client of the caller.
func NewDynamoBackend(client dynamodbstore.API, table string) (*Backend, error) {
	seg, err := dynamodbstore.New(client, table)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: %w", err)
	}

	return &Backend{Plain: &dynamoPlain{api: client, table: table}, Segments: seg}, nil
}

func fingerprintKey(segment string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(segment)},
		dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: dynamoproto.SKFingerprint},
	}
}

// Ping reads the fingerprint item of a segment that no one has: the table answers or it does not.
func (d *dynamoPlain) Ping(ctx context.Context) error {
	_, _, err := d.Fingerprint(ctx, "ping")

	return err
}

// Close does nothing: the client belongs to the connection factory, which holds no connection to close.
func (*dynamoPlain) Close() {}

// Fingerprint implements [Plain].
func (d *dynamoPlain) Fingerprint(ctx context.Context, segment string) (string, bool, error) {
	out, err := d.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(d.table), Key: fingerprintKey(segment), ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return "", false, fmt.Errorf("read the fingerprint: %w: %w", segmentadmin.ErrStore, err)
	}

	attr, is := out.Item[dynamoproto.AttrFingerprint].(*types.AttributeValueMemberS)
	if !is {
		return "", false, nil
	}

	return attr.Value, true, nil
}

// SetFingerprint implements [Plain].
func (d *dynamoPlain) SetFingerprint(ctx context.Context, segment, stamp string) error {
	_, err := d.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.table), Key: fingerprintKey(segment), UpdateExpression: aws.String("SET #f = :f"),
		ExpressionAttributeNames:  map[string]string{"#f": dynamoproto.AttrFingerprint},
		ExpressionAttributeValues: map[string]types.AttributeValue{":f": &types.AttributeValueMemberS{Value: stamp}},
	})
	if err != nil {
		return fmt.Errorf("store the fingerprint: %w: %w", segmentadmin.ErrStore, err)
	}

	return nil
}

// ForgetFingerprint implements [Plain]. REMOVE of an attribute of an item that is not there writes no item.
func (d *dynamoPlain) ForgetFingerprint(ctx context.Context, segment string) error {
	_, err := d.api.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.table), Key: fingerprintKey(segment), UpdateExpression: aws.String("REMOVE #f"),
		ConditionExpression:      aws.String("attribute_exists(#f)"),
		ExpressionAttributeNames: map[string]string{"#f": dynamoproto.AttrFingerprint},
	})
	if err != nil {
		if _, missing := errors.AsType[*types.ConditionalCheckFailedException](err); missing {
			return nil // there was none
		}

		return fmt.Errorf("forget the fingerprint: %w: %w", segmentadmin.ErrStore, err)
	}

	return nil
}
