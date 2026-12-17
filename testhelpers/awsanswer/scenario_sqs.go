package awsanswer

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

func sqsScenario() Scenario {
	return Scenario{
		Name: "SQS SendMessageBatch", Protocol: "application/x-amz-json-1.0", Response: `{"Successful":[],"Failed":[]}`,
		Call: func(ctx context.Context, cfg aws.Config, body []byte) error {
			_, err := sqs.NewFromConfig(cfg).SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
				QueueUrl: aws.String("https://sqs.us-east-1.example/1/q"),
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
