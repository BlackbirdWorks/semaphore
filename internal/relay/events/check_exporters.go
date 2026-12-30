package events

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"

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
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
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

// The codes with which the AWS services refuse an operation to a logged-in identity.
const (
	codeAccessDenied          = "AccessDenied"
	codeAccessDeniedException = "AccessDeniedException"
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

// refusal is the failure of a call that was refused with a code that is no permission refusal: the line names the code.
func refusal(class connectcheck.Class, code string, err error) error {
	if !plainCode(code) {
		return failure(class, err)
	}

	return failure(class, connectcheck.Fixed(refusalCode(code)))
}

// refusalCode is the code word of an answer of a service.
type refusalCode string

// Error implements error.
func (c refusalCode) Error() string { return string(c) }

// plainCode tells whether code is a code word, so that no other text of an answer reaches a line.
func plainCode(code string) bool {
	const longest = 64

	return code != "" && len(code) <= longest && strings.IndexFunc(code, func(r rune) bool {
		return r != '.' && r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) < 0
}

// awsCall is the check of one AWS operation. The credentials are resolved first: a refused role assumption or web
// identity answers with the code of a permission refusal, and is a failed login, not a refusal of the target. denied
// lists the codes with which the target service refuses an operation to a logged-in identity; only they pass.
func awsCall(endpoint string, creds aws.CredentialsProvider, denied []string,
	call func(ctx context.Context) error,
) *Check {
	return connectionCheck(endpoint, func(ctx context.Context) error {
		if creds != nil && !aws.IsCredentialsProvider(creds, aws.AnonymousCredentials{}) {
			if _, err := creds.Retrieve(ctx); err != nil {
				return credentialFailure(err)
			}
		}

		err := call(ctx)
		if err == nil {
			return nil
		}

		return awsFailure(err, denied)
	})
}

// credentialFailure is the failure of resolving credentials: [connectcheck.ClassAuth], or the network class when the
// issuer was not reached.
func credentialFailure(err error) error {
	class := connectcheck.Classify(err)
	if class == connectcheck.ClassOther {
		class = connectcheck.ClassAuth
	}

	if api, ok := errors.AsType[smithy.APIError](err); ok {
		return refusal(class, api.ErrorCode(), err)
	}

	return failure(class, err)
}

// awsFailure classifies the error of an AWS call by its error code, else by the HTTP status.
func awsFailure(err error, denied []string) error {
	api, ok := errors.AsType[smithy.APIError](err)
	if !ok {
		return httpFailure(err)
	}

	code := api.ErrorCode()

	switch {
	case slices.Contains(denied, code):
		return failure(connectcheck.ClassPermission, err)
	case slices.Contains([]string{
		"InvalidAccessKeyId", "SignatureDoesNotMatch", "InvalidToken", "ExpiredToken", "ExpiredTokenException",
		"AuthorizationHeaderMalformed", "UnrecognizedClientException", "InvalidSignatureException",
		"InvalidClientTokenId", "IncompleteSignature", "MissingAuthenticationToken", "InvalidSecurity",
	}, code):
		return refusal(connectcheck.ClassAuth, code, err)
	case slices.Contains([]string{
		"NoSuchBucket", "ResourceNotFoundException", "QueueDoesNotExist",
		"AWS.SimpleQueueService.NonExistentQueue", "PermanentRedirect",
	}, code):
		return refusal(connectcheck.ClassNotFound, code, err)
	}

	class := connectcheck.Classify(err)
	if resp, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		class = statusClass(resp.HTTPStatusCode(), err)
	}

	return refusal(class, code, err)
}

// httpFailure classifies an error that carries no error code.
func httpFailure(err error) error {
	if resp, ok := errors.AsType[*awshttp.ResponseError](err); ok {
		return failure(statusClass(resp.HTTPStatusCode(), err), err)
	}

	return failure(connectcheck.Classify(err), err)
}

// statusClass is the class of an HTTP answer that refuses the call. A 403 alone says too little to be read as a
// refused permission: only a listed code is one.
func statusClass(code int, err error) connectcheck.Class {
	switch code {
	case http.StatusUnauthorized:
		return connectcheck.ClassAuth
	case http.StatusNotFound, http.StatusMovedPermanently:
		return connectcheck.ClassNotFound
	}

	return connectcheck.Classify(err)
}

// s3Check lists one key of the bucket. A write-only identity is refused the listing, which still shows the bucket
// reached and the keys taken.
func s3Check(client *s3.Client, bucket string) *Check {
	return awsCall("s3://"+bucket, client.Options().Credentials, []string{codeAccessDenied},
		func(ctx context.Context) error {
			input := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), MaxKeys: aws.Int32(1)}
			_, err := client.ListObjectsV2(ctx, input)

			return err //nolint:wrapcheck // awsCall classifies and wraps it
		})
}

func kinesisCheck(client *kinesis.Client, name, arn string) *Check {
	input := &kinesis.DescribeStreamSummaryInput{}
	if arn != "" {
		input.StreamARN = aws.String(arn)
	} else {
		input.StreamName = aws.String(name)
	}

	return awsCall(cmp.Or(arn, name), client.Options().Credentials, []string{codeAccessDeniedException}, func(ctx context.Context) error {
		_, err := client.DescribeStreamSummary(ctx, input)

		return err //nolint:wrapcheck // awsCall classifies and wraps it
	})
}

func sqsCheck(client *sqs.Client, queue string) *Check {
	return awsCall(withoutUserinfo(queue), client.Options().Credentials, []string{codeAccessDeniedException, codeAccessDenied, "AWS.SimpleQueueService.AccessDenied"}, func(ctx context.Context) error {
		_, err := client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
			QueueUrl:       aws.String(queue),
			AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
		})

		return err //nolint:wrapcheck // awsCall classifies and wraps it
	})
}

// redshiftCheck lists one statement of the data API, which the exporter writes through: it wakes no cluster.
func redshiftCheck(client *redshiftdata.Client, endpoint string) *Check {
	return awsCall(endpoint, client.Options().Credentials, []string{codeAccessDeniedException}, func(ctx context.Context) error {
		_, err := client.ListStatements(ctx, &redshiftdata.ListStatementsInput{MaxResults: 1})

		return err //nolint:wrapcheck // awsCall classifies and wraps it
	})
}

func dynamoCheck(client *dynamodb.Client, table string) *Check {
	return awsCall(table, client.Options().Credentials, []string{codeAccessDeniedException}, func(ctx context.Context) error {
		_, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})

		return err //nolint:wrapcheck // awsCall classifies and wraps it
	})
}

// postgresCheck opens a pool of its own on the connection and pings it, which needs no right but to log in and to
// connect to the database: a refusal of either is a failure, as every flush would fail.
func postgresCheck(endpoint string, open func() (PostgresReaderPool, error)) *Check {
	return &Check{Endpoint: endpoint, Proves: provesConnect, Run: func(ctx context.Context) error {
		pool, err := open()
		if err != nil {
			return failure(connectcheck.ClassOf(err), err)
		}

		defer pool.Close()

		err = pool.Ping(ctx)

		return failure(postgresClass(err), err)
	}}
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
	// with metadata.full off, sarama builds a client without reaching a broker
	check.Metadata.Full = true

	return connectionCheck(connectcheck.Join(addresses), func(ctx context.Context) error {
		spanName, options := tracing.Background(tracing.ComponentExporter, "kafka connect",
			trace.WithSpanKind(trace.SpanKindClient))
		_, span := providers.Tracer().Start(ctx, spanName, options...)

		defer span.End()

		err := kafkaConnect(addresses, &check)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, string(connectcheck.ClassOf(err)))
		}

		return err
	})
}

func kafkaConnect(addresses []string, cfg *sarama.Config) error {
	client, err := sarama.NewClient(addresses, cfg)
	if err != nil {
		if errors.Is(err, sarama.ErrSASLAuthenticationFailed) {
			return failure(connectcheck.ClassAuth, err)
		}

		return failure(connectcheck.Classify(err), err)
	}

	return failure(connectcheck.ClassOther, client.Close())
}

// googleFailure classifies the error of a call of a Google API, over HTTP or gRPC. Only a refusal of the permission
// of the identity is [connectcheck.ClassPermission]: a disabled API, a closed billing account or a quota is not.
func googleFailure(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, storage.ErrBucketNotExist) {
		return failure(connectcheck.ClassNotFound, err)
	}

	api, ok := errors.AsType[*googleapi.Error](err)
	if !ok {
		return grpcFailure(err)
	}

	reason := ""
	if len(api.Errors) > 0 {
		reason = api.Errors[0].Reason
	}

	switch {
	case api.Code != http.StatusForbidden:
		return failure(statusClass(api.Code, err), err)
	case slices.Contains([]string{"forbidden", "accessDenied", "insufficientPermissions"}, reason):
		return failure(connectcheck.ClassPermission, err)
	}

	return refusal(connectcheck.ClassOther, reason, err)
}

func grpcFailure(err error) error {
	switch status.Code(err) {
	case codes.Unauthenticated:
		return failure(connectcheck.ClassAuth, err)
	case codes.PermissionDenied:
		if reason := errorInfoReason(err); reason != "" && reason != "IAM_PERMISSION_DENIED" {
			return refusal(connectcheck.ClassOther, reason, err)
		}

		return failure(connectcheck.ClassPermission, err)
	case codes.NotFound:
		return failure(connectcheck.ClassNotFound, err)
	case codes.DeadlineExceeded:
		return failure(connectcheck.ClassTimeout, err)
	default:
		return failure(connectcheck.Classify(err), err)
	}
}

// errorInfoReason is the reason that a gRPC answer names, "" when it names none.
func errorInfoReason(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}

	return ""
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

		return azureFailure(err)
	})
}

// azureFailure classifies the error of a call of Azure storage. A credential that got no token is a failed login.
func azureFailure(err error) error {
	if _, ok := errors.AsType[*azidentity.AuthenticationFailedError](err); ok {
		return failure(connectcheck.ClassAuth, err)
	}

	resp, ok := errors.AsType[*azcore.ResponseError](err)
	if !ok {
		return failure(connectcheck.Classify(err), err)
	}

	switch resp.ErrorCode {
	case "AuthorizationPermissionMismatch", "InsufficientAccountPermissions":
		return failure(connectcheck.ClassPermission, err)
	case "AuthenticationFailed":
		return refusal(connectcheck.ClassAuth, resp.ErrorCode, err)
	}

	return refusal(statusClass(resp.StatusCode, err), resp.ErrorCode, err)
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
