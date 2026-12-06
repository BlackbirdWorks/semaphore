package dynamodbexporter

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

// Client is what the exporter needs of a DynamoDB client: one call. The client of the connection factory
// (*dynamodb.Client) is one; a test stands in for it with a fake. The exporter does not close it: the factory owns it
// and gives the same client to every user of the connection.
type Client interface {
	UpdateItem(
		ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options),
	) (*dynamodb.UpdateItemOutput, error)
}

var _ Client = (*dynamodb.Client)(nil)
