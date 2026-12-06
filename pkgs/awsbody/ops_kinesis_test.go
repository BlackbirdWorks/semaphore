package awsbody_test

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

func kinesisScenario() scenario {
	return scenario{
		name: "Kinesis PutRecords", protocol: "application/x-amz-json-1.1",
		response: `{"FailedRecordCount":0,"Records":[]}`,
		call: func(ctx context.Context, cfg aws.Config, body []byte) error {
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
