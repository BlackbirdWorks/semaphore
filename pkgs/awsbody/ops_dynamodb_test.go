package awsbody_test

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func dynamoScenario() scenario {
	return scenario{
		name: "DynamoDB PutItem", protocol: "application/x-amz-json-1.0", response: `{}`,
		call: func(ctx context.Context, cfg aws.Config, body []byte) error {
			_, err := dynamodb.NewFromConfig(cfg).PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String("t"),
				Item: map[string]types.AttributeValue{
					"id":   &types.AttributeValueMemberS{Value: "1"},
					"body": &types.AttributeValueMemberB{Value: body},
				},
			})
			if err != nil {
				return fmt.Errorf("put item: %w", err)
			}

			return nil
		},
	}
}
