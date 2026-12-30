package events

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/IBM/sarama"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/redshiftdata"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The reasons of the exporters that have no start check.
const (
	notCheckedFile    = "it writes to the local disk and has no connection"
	notCheckedLog     = "it writes to the log of the relay and has no connection"
	notCheckedOTel    = "it sends through the telemetry export of the relay, which reports its own state"
	notCheckedWebhook = "a webhook has no call that delivers nothing"
)

// The postgresql codes of the failures that the check names.
const (
	pgClassAuthorization = "28"
	pgInvalidCatalog     = "3D000"
	pgPrivilege          = "42501"
)

// connectionCheck is a check that proves the connect of a connection (reached, and the login taken): an answer that
// only refuses the call to the identity is a pass ([allowRefused]), so an identity that may only write needs no more
// rights than the exporter has.
func connectionCheck(endpoint string, run func(ctx context.Context) error) *Check {
	return &Check{
		Endpoint: endpoint, Proves: provesConnect,
		Run: func(ctx context.Context) error { return allowRefused(run(ctx)) },
	}
}

// failure is the error of a check from the error of a client, with the class it was read as; nil for nil.
func failure(class connectcheck.Class, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("connection check: %w", connectcheck.FailBecause(class, err))
}

// awsFailure classifies the error of an AWS call by its error code, else by the HTTP status.
func awsFailure(err error) error {
	if err == nil {
		return nil
	}

	return failure(awsClass(err), err)
}

func awsClass(err error) connectcheck.Class {
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "InvalidAccessKeyId", "SignatureDoesNotMatch", "InvalidToken", "ExpiredToken", "ExpiredTokenException",
			"AuthorizationHeaderMalformed", "UnrecognizedClientException", "InvalidSignatureException",
			"InvalidClientTokenId", "IncompleteSignature", "MissingAuthenticationToken":
			return connectcheck.ClassAuth
		case "AccessDenied", "AccessDeniedException", "Forbidden", "AWS.SimpleQueueService.AccessDenied":
			return connectcheck.ClassPermission
		case "NoSuchBucket", "ResourceNotFoundException", "QueueDoesNotExist",
			"AWS.SimpleQueueService.NonExistentQueue", "PermanentRedirect":
			return connectcheck.ClassNotFound
		}
	}

	if resp, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		return statusClass(resp.HTTPStatusCode(), err)
	}

	return connectcheck.Classify(err)
}

// statusClass is the class of an HTTP answer that refuses the call.
func statusClass(code int, err error) connectcheck.Class {
	switch code {
	case http.StatusUnauthorized:
		return connectcheck.ClassAuth
	case http.StatusForbidden:
		return connectcheck.ClassPermission
	case http.StatusNotFound, http.StatusMovedPermanently:
		return connectcheck.ClassNotFound
	}

	return connectcheck.Classify(err)
}

// s3Check lists one key of the bucket. A write-only identity is refused the listing, which still shows the bucket
// reached and the keys taken.
func s3Check(client *s3.Client, bucket string) *Check {
	return connectionCheck("s3://"+bucket, func(ctx context.Context) error {
		_, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(1)})

		return awsFailure(err)
	})
}

func kinesisCheck(client *kinesis.Client, name, arn string) *Check {
	input := &kinesis.DescribeStreamSummaryInput{}
	if arn != "" {
		input.StreamARN = aws.String(arn)
	} else {
		input.StreamName = aws.String(name)
	}

	return connectionCheck(cmp.Or(arn, name), func(ctx context.Context) error {
		_, err := client.DescribeStreamSummary(ctx, input)

		return awsFailure(err)
	})
}

func sqsCheck(client *sqs.Client, queue string) *Check {
	return connectionCheck(withoutUserinfo(queue), func(ctx context.Context) error {
		_, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
			QueueUrl:       aws.String(queue),
			AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
		})

		return awsFailure(err)
	})
}

// redshiftCheck lists one statement of the data API, which the exporter writes through: it wakes no cluster.
func redshiftCheck(client *redshiftdata.Client, endpoint string) *Check {
	return connectionCheck(endpoint, func(ctx context.Context) error {
		_, err := client.ListStatements(ctx, &redshiftdata.ListStatementsInput{MaxResults: 1})

		return awsFailure(err)
	})
}

func dynamoCheck(client *dynamodb.Client, table string) *Check {
	return connectionCheck(table, func(ctx context.Context) error {
		_, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})

		return awsFailure(err)
	})
}

// postgresCheck opens a pool of its own on the connection and pings it, which needs no right but to log in.
func postgresCheck(endpoint string, open func() (PostgresReaderPool, error)) *Check {
	return connectionCheck(endpoint, func(ctx context.Context) error {
		pool, err := open()
		if err != nil {
			return failure(connectcheck.ClassOf(err), err)
		}

		defer pool.Close()

		err = pool.Ping(ctx)

		return failure(postgresClass(err), err)
	})
}

func postgresClass(err error) connectcheck.Class {
	if server, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch {
		case strings.HasPrefix(server.Code, pgClassAuthorization):
			return connectcheck.ClassAuth
		case server.Code == pgInvalidCatalog:
			return connectcheck.ClassNotFound
		case server.Code == pgPrivilege:
			return connectcheck.ClassPermission
		}

		return connectcheck.ClassOther
	}

	return connectcheck.Classify(err)
}

// mongoCheck makes a client of its own on the connection and sends ping, which needs no right.
func mongoCheck(endpoint string, open func() (MongoReaderClient, error)) *Check {
	return connectionCheck(endpoint, func(ctx context.Context) error {
		client, err := open()
		if err != nil {
			return failure(connectcheck.ClassOf(err), err)
		}

		defer disconnect(ctx, client)

		err = client.Ping(ctx)

		switch {
		case err == nil:
			return nil
		case mongoclient.Refused(err):
			return failure(connectcheck.ClassAuth, err)
		}

		return failure(connectcheck.Classify(err), err)
	})
}

// kafkaCheck connects to the brokers with the settings of the exporter (TLS and SASL included) and reads the metadata,
// which a producer does before its first send and which needs no right of its own. sarama takes no context: the
// bound of the check is kept by the runner, and the timeouts of the settings end the attempt.
func kafkaCheck(cfg *sarama.Config, addresses []string, providers tracing.Providers) *Check {
	check := *cfg
	check.Metadata.Retry.Max = 0

	return connectionCheck(connectcheck.Join(addresses), func(ctx context.Context) error {
		spanName, options := tracing.Background(tracing.ComponentExporter, "kafka connect",
			trace.WithSpanKind(trace.SpanKindClient))
		_, span := providers.Tracer().Start(ctx, spanName, options...)

		defer span.End()

		client, err := sarama.NewClient(addresses, &check)
		if err != nil {
			if errors.Is(err, sarama.ErrSASLAuthenticationFailed) {
				return failure(connectcheck.ClassAuth, err)
			}

			return failure(connectcheck.Classify(err), err)
		}

		return failure(connectcheck.ClassOther, client.Close())
	})
}

// googleFailure classifies the error of a call of a Google API, over HTTP or gRPC.
func googleFailure(err error) error {
	if err == nil {
		return nil
	}

	return failure(googleClass(err), err)
}

func googleClass(err error) connectcheck.Class {
	if errors.Is(err, storage.ErrBucketNotExist) {
		return connectcheck.ClassNotFound
	}

	if api, ok := errors.AsType[*googleapi.Error](err); ok {
		return statusClass(api.Code, err)
	}

	code := status.Code(err)
	if code == codes.Unauthenticated {
		return connectcheck.ClassAuth
	}

	if code == codes.PermissionDenied {
		return connectcheck.ClassPermission
	}

	if code == codes.NotFound {
		return connectcheck.ClassNotFound
	}

	if code == codes.DeadlineExceeded {
		return connectcheck.ClassTimeout
	}

	return connectcheck.Classify(err)
}

func gcsCheck(bucket string, options []option.ClientOption) *Check {
	return connectionCheck("gs://"+bucket, func(ctx context.Context) error {
		client, err := storage.NewClient(ctx, options...)
		if err != nil {
			return failure(connectcheck.ClassAuth, err) // building makes no call: the credentials did not resolve
		}

		//nolint:errcheck // best-effort close of the client of the check
		defer client.Close()

		_, err = client.Bucket(bucket).Attrs(ctx)

		return googleFailure(err)
	})
}

func pubsubCheck(project, topic string, options []option.ClientOption) *Check {
	name := topic
	if !strings.HasPrefix(name, "projects/") {
		name = "projects/" + project + "/topics/" + topic
	}

	return connectionCheck(name, func(ctx context.Context) error {
		client, err := pubsub.NewClient(ctx, project, options...)
		if err != nil {
			return failure(connectcheck.ClassAuth, err)
		}

		//nolint:errcheck // best-effort close of the client of the check
		defer client.Close()

		_, err = client.TopicAdminClient.GetTopic(ctx, &pubsubpb.GetTopicRequest{Topic: name})

		return googleFailure(err)
	})
}

func bigqueryCheck(project, dataset string, options []option.ClientOption) *Check {
	return connectionCheck(project+"/"+dataset, func(ctx context.Context) error {
		client, err := bigquery.NewClient(ctx, project, options...)
		if err != nil {
			return failure(connectcheck.ClassAuth, err)
		}

		//nolint:errcheck // best-effort close of the client of the check
		defer client.Close()

		_, err = client.Dataset(dataset).Metadata(ctx)

		return googleFailure(err)
	})
}

// azureCheck reads the properties of the container with the credential of the exporter.
func azureCheck(account, key, container string, options *azblob.ClientOptions) *Check {
	endpoint := "https://" + account + ".blob.core.windows.net/"

	return connectionCheck(endpoint+container, func(ctx context.Context) error {
		client, err := azureClient(endpoint, account, key, options)
		if err != nil {
			return failure(connectcheck.ClassAuth, err)
		}

		_, err = client.ServiceClient().NewContainerClient(container).GetProperties(ctx, nil)
		if err == nil {
			return nil
		}

		if resp, ok := errors.AsType[*azcore.ResponseError](err); ok {
			if resp.ErrorCode == "AuthenticationFailed" {
				return failure(connectcheck.ClassAuth, err)
			}

			return failure(statusClass(resp.StatusCode, err), err)
		}

		return failure(connectcheck.Classify(err), err)
	})
}

func azureClient(endpoint, account, key string, options *azblob.ClientOptions) (*azblob.Client, error) {
	if key == "" {
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("default Azure credential: %w", err)
		}

		client, err := azblob.NewClient(endpoint, cred, options)
		if err != nil {
			return nil, fmt.Errorf("azure blob client: %w", err)
		}

		return client, nil
	}

	cred, err := azblob.NewSharedKeyCredential(account, key)
	if err != nil {
		return nil, fmt.Errorf("azure shared key: %w", err)
	}

	client, err := azblob.NewClientWithSharedKeyCredential(endpoint, cred, options)
	if err != nil {
		return nil, fmt.Errorf("azure blob client: %w", err)
	}

	return client, nil
}

// hostsOf is the host list of a connection URI, without the scheme, the user, the password, the path and the options.
// It reads no DNS.
func hostsOf(uri string) string {
	_, rest, found := strings.Cut(uri, "://")
	if !found {
		return ""
	}

	// the user info first: a password that is not escaped may hold a slash or a question mark, and no part of it must
	// be left over
	rest = rest[strings.LastIndex(rest, "@")+1:]
	rest, _, _ = strings.Cut(rest, "/")
	rest, _, _ = strings.Cut(rest, "?")

	return rest
}

// withoutUserinfo is an address without user, password, query and fragment, "" when it does not parse.
func withoutUserinfo(address string) string {
	parsed, err := url.Parse(address)
	if err != nil {
		return ""
	}

	parsed.User, parsed.RawQuery, parsed.Fragment = nil, "", ""

	return parsed.String()
}

// hostPort joins the host and the port of a parsed database setting.
func hostPort(host string, port uint16) string { return host + ":" + strconv.Itoa(int(port)) }
