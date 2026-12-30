package s3store

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// Check sends HeadBucket through the client of the connection, with its region, endpoint and credentials. HeadBucket
// needs
// s3:ListBucket, which the identity of a flag source needs for its listings anyway. The error is a [connectcheck.Error]
// read from the API error code of the SDK; it holds no bucket name and no credential.
func (s *Store) Check(ctx context.Context) error {
	err := s.held(ctx)

	fetch, held := errors.AsType[*objectstore.FetchError](err)
	if held && fetch.Held {
		// the text of the cause is a sentinel and a time: it holds no address and no secret
		return fmt.Errorf("connection check: %w",
			connectcheck.FailBecause(connectcheck.ClassWaiting, connectcheck.Fixed(fetch.Err)))
	}

	if err != nil {
		return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOther, err))
	}

	client, err := s.provider.S3(ctx, s.connection)
	if err != nil {
		return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOther, err))
	}

	_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(s.bucket)})
	if err == nil {
		return nil
	}

	//nolint:errcheck // for the hold only: the check reports its own class
	_ = s.failed(err, false)

	return fmt.Errorf("connection check: %w", connectcheck.FailBecause(classOf(err), err))
}

func classOf(err error) connectcheck.Class {
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "NoSuchBucket", "NotFound", "PermanentRedirect", "MovedPermanently":
			return connectcheck.ClassNotFound
		case "AccessDenied", "Forbidden":
			return connectcheck.ClassPermission
		case "InvalidAccessKeyId",
			"SignatureDoesNotMatch",
			"InvalidToken",
			"ExpiredToken",
			"AuthorizationHeaderMalformed":
			return connectcheck.ClassAuth
		}
	}

	if resp, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		switch resp.HTTPStatusCode() {
		case http.StatusNotFound, http.StatusMovedPermanently:
			return connectcheck.ClassNotFound
		case http.StatusForbidden:
			return connectcheck.ClassPermission
		case http.StatusUnauthorized:
			return connectcheck.ClassAuth
		}
	}

	return connectcheck.Classify(err)
}
