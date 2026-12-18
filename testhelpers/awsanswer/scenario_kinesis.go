package awsanswer

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

func kinesisScenario() Scenario {
	return Scenario{
		Name: "Kinesis PutRecords", Protocol: "application/x-amz-json-1.1",
		Response: `{"FailedRecordCount":0,"Records":[]}`,
		Call: func(ctx context.Context, cfg aws.Config, body []byte) error {
			_, err := kinesis.NewFromConfig(cfg).PutRecords(ctx, &kinesis.PutRecordsInput{
				StreamName: aws.String("s"),
				Records:    []types.PutRecordsRequestEntry{{Data: body, PartitionKey: aws.String("p")}},
			})
			if err != nil {
				return fmt.Errorf("put records: %w", err)
			}

			return nil
		},
	}
}
