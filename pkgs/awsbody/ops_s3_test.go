package awsbody_test

import (
	"bytes"
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func s3Scenario() scenario {
	return scenario{
		name: "S3 PutObject", protocol: "application/xml", response: "<PutObjectResult/>",
		call: func(ctx context.Context, cfg aws.Config, body []byte) error {
			client := s3.NewFromConfig(cfg, func(opts *s3.Options) { opts.UsePathStyle = true })

			_, err := client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String("b"), Key: aws.String("k"), Body: bytes.NewReader(body),
			})
			if err != nil {
				return fmt.Errorf("put object: %w", err)
			}

			return nil
		},
	}
}
