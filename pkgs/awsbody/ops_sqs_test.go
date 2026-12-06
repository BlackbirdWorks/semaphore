package awsbody_test

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

func sqsScenario() scenario {
	return scenario{
		name: "SQS SendMessageBatch", protocol: "application/x-amz-json-1.0", response: `{"Successful":[],"Failed":[]}`,
		call: func(ctx context.Context, cfg aws.Config, body []byte) error {
			_, err := sqs.NewFromConfig(cfg).SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
				QueueUrl: aws.String("http://sqs.us-east-1.example/1/q"),
				Entries: []types.SendMessageBatchRequestEntry{
					{Id: aws.String("a"), MessageBody: aws.String(string(body))},
				},
			})
			if err != nil {
				return fmt.Errorf("send message batch: %w", err)
			}

			return nil
		},
	}
}
