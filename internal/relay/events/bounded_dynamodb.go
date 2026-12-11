package events

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

// boundedDynamoDB gives each call to DynamoDB its own deadline. The roll-up folds a bucket with a few hundred calls and
// has no bound on the whole fold, but a call whose response stalls after the headers (the shared HTTP client has a
// response header timeout and no total one) must not hold the loop until the process ends.
type boundedDynamoDB struct {
	client  *dynamodb.Client
	timeout time.Duration
}

func (b boundedDynamoDB) Query(
	ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()

	out, err := b.client.Query(ctx, params, optFns...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}

	return out, nil
}

func (b boundedDynamoDB) BatchGetItem(
	ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()

	out, err := b.client.BatchGetItem(ctx, params, optFns...)
	if err != nil {
		return nil, fmt.Errorf("batch get: %w", err)
	}

	return out, nil
}

func (b boundedDynamoDB) UpdateItem(
	ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()

	out, err := b.client.UpdateItem(ctx, params, optFns...)
	if err != nil {
		return nil, fmt.Errorf("update item: %w", err)
	}

	return out, nil
}

func (b boundedDynamoDB) BatchWriteItem(
	ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()

	out, err := b.client.BatchWriteItem(ctx, params, optFns...)
	if err != nil {
		return nil, fmt.Errorf("batch write: %w", err)
	}

	return out, nil
}
