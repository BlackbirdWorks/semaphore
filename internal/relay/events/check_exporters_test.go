package events_test

import (
	"cmp"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/api/option"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
)

const checkConnections = `version: 2
connections:
  s3c: {type: s3, region: us-east-1, bucket: acme-events, endpoint: "http://store.test", pathStyle: true,
        retry: {maxAttempts: 1}, credentials: &static {type: static, accessKeyId: {fromEnv: AK},
        secretAccessKey: {fromEnv: SK}}}
  kin: {type: kinesis, region: eu-west-1, endpoint: "http://store.test", retry: {maxAttempts: 1},
        credentials: *static}
  sqsc: {type: sqs, region: us-west-2, endpoint: "http://store.test", retry: {maxAttempts: 1},
         queueUrl: "http://store.test/queue/q", credentials: *static}
  rs: {type: redshift, region: us-east-2, endpoint: "http://store.test", retry: {maxAttempts: 1},
       credentials: *static}
  ddb: {type: dynamodb, region: eu-west-1, endpoint: "http://store.test", retry: {maxAttempts: 1},
        credentials: *static}
  s3r: {type: s3, region: us-east-1, bucket: acme-events, endpoint: "http://store.test", pathStyle: true,
        retry: {maxAttempts: 1}, credentials: {type: webIdentity, roleArn: "arn:aws:iam::123456789012:role/r",
        tokenFile: "TOKENFILE"}}
  pg: {type: postgresql, uri: {fromEnv: PGURI}}
  mg: {type: mongodb, uri: {fromEnv: MGURI}, database: d}
  mgodd: {type: mongodb, uri: {fromEnv: MGODD}, database: d}
`

const (
	connS3C         = "s3c"
	connKin         = "kin"
	connDDB         = "ddb"
	ownCheckName    = "exporters.e"
	usageTableName  = "semaphore_usage"
	azureEndpoint   = "https://acc.blob.core.windows.net/c"
	s3Endpoint      = "s3://acme-events"
	pgEndpoint      = "db.test:5433"
	mongoEndpoint   = "db.test:27018"
	mongoEntry      = "{kind: mongodb, connection: mg, eventType: usage}"
	bqEndpoint      = "p/d"
	spanFailed      = "Error"
	pgEntry         = "{kind: postgresql, connection: pg, eventType: usage}"
	gcsEndpoint     = "gs://b"
	pubsubTopicName = "projects/p/topics/t"
	kindOTelName    = "opentelemetry"
)

var errNotUsedByCheck = errors.New("not used")

// pingDouble stands for the pool of postgresql and the client of mongodb: its ping ends with err.
type pingDouble struct{ err error }

type mongoDouble struct{ pingDouble }

// finalError is a transport error that the Azure SDK does not try again.
type finalError struct{ error }

// answerTransport answers every request from memory with one status and body, or fails it with err.
type answerTransport struct {
	err         error
	contentType string
	body        string
	header      string
	status      int
}

func (a answerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if a.err != nil {
		return nil, a.err
	}

	header := http.Header{"Content-Type": {a.contentType}}
	if a.header != "" {
		header.Set("X-Ms-Error-Code", a.header)
	}

	return &http.Response{
		StatusCode: a.status, Header: header, Body: io.NopCloser(strings.NewReader(a.body)), Request: req,
	}, nil
}

func (p pingDouble) Ping(context.Context) error { return p.err }

func (pingDouble) Querier() postgresstore.QueryFunc { return nil }

func (pingDouble) Close() {}

func (mongoDouble) Find(context.Context, string, bson.D, *options.FindOptionsBuilder) (*mongo.Cursor, error) {
	return nil, errNotUsedByCheck
}

func (mongoDouble) Disconnect(context.Context) error { return nil }

func checkEnv() map[string]string {
	return map[string]string{
		"AK": testsecret.Decode("QUtJQUVYQU1QTEVLRVk="), "SK": testsecret.Decode("czNjcmV0LWNoZWNrLWtleS12YWx1ZQ=="),
		"PGURI": "postgres://u@db.test:5433/d", "MGURI": "mongodb://db.test:27018/d",
		// a password with a slash and a question mark that are not escaped
		"MGODD": testsecret.Decode("bW9uZ29kYjovL3U6cGEvcz9zQGRiLnRlc3Q6MjcwMTgvZA=="),
		"AZ":    "c2VjcmV0", "HOOK": "http://hooks.test/x",
	}
}

func refusedDial() error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
}

func xmlError(code string) answerTransport {
	return answerTransport{
		status: http.StatusForbidden, contentType: "application/xml",
		body: "<Error><Code>" + code + "</Code><Message>m</Message></Error>",
	}
}

func jsonError(httpStatus int, code string) answerTransport {
	return answerTransport{
		status: httpStatus, contentType: "application/x-amz-json-1.0", body: `{"__type":"` + code + `","message":"m"}`,
	}
}

func (finalError) NonRetriable() {}

func (f finalError) Unwrap() error { return f.error }

// googleRefusal is the body of a 403 of a Google API with its reason.
func googleRefusal(reason string) string {
	return `{"error":{"code":403,"message":"m","errors":[{"reason":"` + reason + `"}]}}`
}

// runCheck builds the one exporter of the entry and runs its check.
func runCheck(
	t *testing.T, entry string, builder *events.Builder, transport http.RoundTripper, extra ...connection.Option,
) (*events.Check, error) {
	t.Helper()

	token := filepath.Join(t.TempDir(), "web-identity")
	require.NoError(t, os.WriteFile(token, []byte("web identity of the test"), 0o600))

	connections := strings.Replace(checkConnections, "TOKENFILE", filepath.ToSlash(token), 1)
	cfg, opts := parseDoc(t, connections+"exporters:\n  e: "+entry+"\n", checkEnv())
	builder.Secrets = opts

	if transport != nil {
		builder.Factory = connectionFactory(t, cfg, opts, connection.WithRoundTripper(transport))
		builder.Seams = &events.ClientSeams{RoundTripper: transport}
	} else {
		builder.Factory = connectionFactory(t, cfg, opts, extra...)
	}

	defs, err := builder.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, defs, 1)

	if closer := defs[0].Closer; closer != nil {
		t.Cleanup(func() { assert.NoError(t, closer.Close()) })
	}

	check := defs[0].Check
	require.NotNil(t, check)

	if check.Run == nil {
		return check, nil
	}

	err = check.Run(t.Context())

	return check, err //nolint:wrapcheck // the test reads the class of the error of the check
}

// Every exporter kind has a check of its connection: it passes for a store that answers, also one that refuses the call
// to the identity, and fails with the class of a refused dial or a refused login. A kind with no call to make says why.
func TestBuilder_Exporters_Check(t *testing.T) {
	t.Parallel()

	const (
		s3Entry      = "{kind: s3, connection: s3c}"
		kinesisEntry = "{kind: kinesis, connection: kin, streamName: st}"
		sqsEntry     = "{kind: sqs, connection: sqsc}"
		rsEntry      = "{kind: redshift, connection: rs, database: db, clusterIdentifier: cl}"
		ddbEntry     = "{kind: dynamodb, connection: ddb, eventType: usage}"
		azEntry      = "{kind: azureBlobStorage, container: c, accountName: acc, accountKey: {fromEnv: AZ}}"
	)

	down := answerTransport{err: refusedDial()}
	okJSON := answerTransport{status: http.StatusOK, contentType: "application/x-amz-json-1.0", body: "{}"}

	tests := []struct {
		name           string
		entry          string
		transport      http.RoundTripper
		ping           error
		wantClass      connectcheck.Class
		wantConnection string
		wantEndpoint   string
		wantNotChecked string
		wantDetail     string
	}{
		{
			name: "s3 up, write only", entry: s3Entry, transport: xmlError("AccessDenied"),
			wantConnection: connS3C, wantEndpoint: s3Endpoint,
		},
		{
			name: "s3 role refused", entry: "{kind: s3, connection: s3r}", transport: xmlError("AccessDenied"),
			wantClass: connectcheck.ClassAuth, wantDetail: `error "AccessDenied"`,
			wantConnection: "s3r", wantEndpoint: s3Endpoint,
		},
		{
			name: "s3 clock skew", entry: s3Entry, transport: xmlError("RequestTimeTooSkewed"),
			wantClass: connectcheck.ClassOther, wantDetail: `error "RequestTimeTooSkewed"`,
			wantConnection: connS3C, wantEndpoint: s3Endpoint,
		},
		{
			name: "s3 unlisted refusal", entry: s3Entry, transport: xmlError("NotSignedUp"),
			wantClass: connectcheck.ClassOther, wantDetail: `error "NotSignedUp"`,
			wantConnection: connS3C, wantEndpoint: s3Endpoint,
		},
		{
			name: "s3 invalid security", entry: s3Entry, transport: xmlError("InvalidSecurity"),
			wantClass: connectcheck.ClassAuth, wantConnection: connS3C, wantEndpoint: s3Endpoint,
		},
		{
			name: "s3 down", entry: s3Entry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: connS3C, wantEndpoint: s3Endpoint,
		},
		{
			name: "s3 wrong key", entry: s3Entry, transport: xmlError("InvalidAccessKeyId"),
			wantClass: connectcheck.ClassAuth, wantConnection: connS3C, wantEndpoint: s3Endpoint,
		},
		{name: "kinesis up", entry: kinesisEntry, transport: okJSON, wantConnection: connKin, wantEndpoint: "st"},
		{
			name: "kinesis down", entry: kinesisEntry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: connKin, wantEndpoint: "st",
		},
		{
			name: "sqs up, send only", entry: sqsEntry,
			transport:      jsonError(http.StatusForbidden, "AccessDeniedException"),
			wantConnection: "sqsc", wantEndpoint: "http://store.test/queue/q",
		},
		{
			name: "sqs down", entry: sqsEntry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: "sqsc", wantEndpoint: "http://store.test/queue/q",
		},
		{name: "redshift up", entry: rsEntry, transport: okJSON, wantConnection: "rs", wantEndpoint: "cl"},
		{
			name: "redshift down", entry: rsEntry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: "rs", wantEndpoint: "cl",
		},
		{
			name: "dynamodb up, write only", entry: ddbEntry,
			transport:      jsonError(http.StatusBadRequest, "AccessDeniedException"),
			wantConnection: connDDB, wantEndpoint: usageTableName,
		},
		{
			name: "dynamodb no table", entry: ddbEntry,
			transport: jsonError(http.StatusBadRequest, "ResourceNotFoundException"),
			wantClass: connectcheck.ClassNotFound, wantConnection: connDDB, wantEndpoint: usageTableName,
		},
		{
			name: "dynamodb down", entry: ddbEntry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: connDDB, wantEndpoint: usageTableName,
		},
		{
			name: "azure up, write only", entry: azEntry,
			transport: answerTransport{
				status: http.StatusForbidden, header: "AuthorizationPermissionMismatch",
			},
			wantConnection: ownCheckName, wantEndpoint: azureEndpoint,
		},
		{
			name: "azure wrong key", entry: azEntry,
			transport:      answerTransport{status: http.StatusForbidden, header: "AuthenticationFailed"},
			wantClass:      connectcheck.ClassAuth,
			wantConnection: ownCheckName, wantEndpoint: azureEndpoint,
		},
		{
			name: "azure no container", entry: azEntry,
			transport:      answerTransport{status: http.StatusNotFound, header: "ContainerNotFound"},
			wantClass:      connectcheck.ClassNotFound,
			wantConnection: ownCheckName, wantEndpoint: azureEndpoint,
		},
		{
			name: "azure down", entry: azEntry,
			transport: answerTransport{err: finalError{refusedDial()}}, wantClass: connectcheck.ClassRefused,
			wantConnection: ownCheckName, wantEndpoint: azureEndpoint,
		},
		{
			name: "azure network rule", entry: azEntry,
			transport: answerTransport{status: http.StatusForbidden, header: "AuthorizationFailure"},
			wantClass: connectcheck.ClassOther, wantDetail: `error "AuthorizationFailure"`,
			wantConnection: ownCheckName, wantEndpoint: azureEndpoint,
		},
		{
			name: "postgresql no database", entry: pgEntry,
			ping: &pgconn.PgError{Code: "3D000"}, wantClass: connectcheck.ClassNotFound,
			wantConnection: "pg", wantEndpoint: pgEndpoint,
		},
		{
			name: "postgresql no connect right", entry: pgEntry,
			ping: &pgconn.PgError{Code: "42501"}, wantClass: connectcheck.ClassPermission,
			wantConnection: "pg", wantEndpoint: pgEndpoint,
		},
		{
			name: "postgresql starting up", entry: pgEntry,
			ping: &pgconn.PgError{Code: "57P03"}, wantClass: connectcheck.ClassOther,
			wantConnection: "pg", wantEndpoint: pgEndpoint,
		},
		{
			name: "mongodb wrong password", entry: mongoEntry,
			ping: mongo.CommandError{Code: 18}, wantClass: connectcheck.ClassAuth,
			wantConnection: "mg", wantEndpoint: mongoEndpoint,
		},
		{
			name: "postgresql up", entry: pgEntry,
			wantConnection: "pg", wantEndpoint: pgEndpoint,
		},
		{
			name: "postgresql down", entry: pgEntry,
			ping: refusedDial(), wantClass: connectcheck.ClassRefused,
			wantConnection: "pg", wantEndpoint: pgEndpoint,
		},
		{
			name: "postgresql wrong password", entry: pgEntry,
			ping: &pgconn.PgError{Code: "28P01"}, wantClass: connectcheck.ClassAuth,
			wantConnection: "pg", wantEndpoint: pgEndpoint,
		},
		{
			name: "mongodb up", entry: mongoEntry,
			wantConnection: "mg", wantEndpoint: mongoEndpoint,
		},
		{
			name: "mongodb down", entry: mongoEntry,
			ping: refusedDial(), wantClass: connectcheck.ClassRefused,
			wantConnection: "mg", wantEndpoint: mongoEndpoint,
		},
		{
			name:           "mongodb endpoint without the password",
			entry:          "{kind: mongodb, connection: mgodd, eventType: usage}",
			wantConnection: "mgodd",
			wantEndpoint:   mongoEndpoint,
		},
		{
			name: kindWebhook, entry: "{kind: webhook, endpointUrl: {fromEnv: HOOK}}",
			wantConnection: ownCheckName, wantNotChecked: "a webhook has no call that delivers nothing",
		},
		{
			name: "file", entry: "{kind: file, outputDir: out}",
			wantConnection: ownCheckName, wantNotChecked: "it writes to the local disk and has no connection",
		},
		{
			name: "log", entry: "{kind: log}",
			wantConnection: ownCheckName,
			wantNotChecked: "it writes to the log of the relay and has no connection",
		},
		{
			name: kindOTelName, entry: "{kind: opentelemetry}",
			wantConnection: ownCheckName,
			wantNotChecked: "it sends through the telemetry export of the relay, which reports its own state",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := &events.Builder{
				PostgresReader: func() (events.PostgresReaderPool, error) { return pingDouble{err: tt.ping}, nil },
				MongoReader: func() (events.MongoReaderClient, error) {
					return mongoDouble{pingDouble{err: tt.ping}}, nil
				},
			}

			check, err := runCheck(t, tt.entry, builder, tt.transport)

			assert.Equal(t, tt.wantConnection, check.Connection)
			assert.Equal(t, tt.wantEndpoint, check.Endpoint)
			assert.Equal(t, tt.wantNotChecked, check.NotChecked)
			assertClass(t, tt.wantClass, err)

			if tt.wantDetail != "" {
				assert.Equal(t, tt.wantDetail, connectcheck.Detail(err))
			}
		})
	}
}

// assertClass checks the class of the error of a check; the empty class is a pass.
func assertClass(t *testing.T, want connectcheck.Class, err error) {
	t.Helper()

	if want == "" {
		assert.NoError(t, err, connectcheck.Detail(err))

		return
	}

	require.Error(t, err)
	assert.Equal(t, want, connectcheck.ClassOf(err), connectcheck.Detail(err))
	assert.NotContains(t, err.Error(), "s3cret")
}

// The google cloud kinds check their bucket, topic or dataset, through a local server or a transport of the test.
func TestBuilder_Exporters_Check_Google(t *testing.T) {
	t.Parallel()

	const (
		gcsEntry = "{kind: googleStorage, bucket: b}"
		bqEntry  = "{kind: bigquery, projectId: p, datasetId: d}"
		psEntry  = "{kind: pubsub, projectId: p, topic: t}"
	)

	// not retried by the storage and bigquery clients
	unreachable := &net.DNSError{Err: "no such host", Name: "store.test", IsNotFound: true}
	disabled, detailErr := status.New(codes.PermissionDenied, "m").WithDetails(&errdetails.ErrorInfo{
		Reason: "SERVICE_DISABLED",
	})
	require.NoError(t, detailErr)

	tests := []struct {
		name         string
		entry        string
		body         string
		call         error
		transport    error
		wantClass    connectcheck.Class
		wantEndpoint string
		wantDetail   string
		status       int
		topic        bool
	}{
		{name: "gcs up", entry: gcsEntry, status: http.StatusOK, wantEndpoint: gcsEndpoint},
		{
			name: "gcs up, write only", entry: gcsEntry, status: http.StatusForbidden,
			body: googleRefusal("forbidden"), wantEndpoint: gcsEndpoint,
		},
		{
			name: "gcs billing disabled", entry: gcsEntry, status: http.StatusForbidden,
			body: googleRefusal("accountDisabled"), wantClass: connectcheck.ClassOther,
			wantDetail: `error "accountDisabled"`, wantEndpoint: gcsEndpoint,
		},
		{
			name: "gcs no bucket", entry: gcsEntry, status: http.StatusNotFound,
			wantClass: connectcheck.ClassNotFound, wantEndpoint: gcsEndpoint,
		},
		{
			name: "gcs down", entry: gcsEntry, transport: unreachable,
			wantClass: connectcheck.ClassDNS, wantEndpoint: gcsEndpoint,
		},
		{name: "bigquery up", entry: bqEntry, status: http.StatusOK, wantEndpoint: bqEndpoint},
		{
			name: "bigquery up, insert only", entry: bqEntry, status: http.StatusForbidden,
			body: googleRefusal("accessDenied"), wantEndpoint: bqEndpoint,
		},
		{
			name: "bigquery refused login", entry: bqEntry, status: http.StatusUnauthorized,
			wantClass: connectcheck.ClassAuth, wantEndpoint: bqEndpoint,
		},
		{
			name: "bigquery down", entry: bqEntry, transport: unreachable,
			wantClass: connectcheck.ClassDNS, wantEndpoint: bqEndpoint,
		},
		{name: "pubsub up", entry: psEntry, topic: true, wantEndpoint: pubsubTopicName},
		{
			name: "pubsub up, publish only", entry: psEntry, call: status.Error(codes.PermissionDenied, "m"),
			wantEndpoint: pubsubTopicName,
		},
		{
			name: "pubsub api disabled", entry: psEntry, call: disabled.Err(),
			wantClass: connectcheck.ClassOther, wantDetail: `error "SERVICE_DISABLED"`,
			wantEndpoint: pubsubTopicName,
		},
		{
			name: "pubsub down", entry: psEntry, call: refusedDial(),
			wantClass: connectcheck.ClassRefused, wantEndpoint: pubsubTopicName,
		},
		{
			name: "pubsub no topic", entry: psEntry, wantClass: connectcheck.ClassNotFound,
			wantEndpoint: pubsubTopicName,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var opts []option.ClientOption

			switch {
			case tt.transport != nil:
				opts = []option.ClientOption{option.WithHTTPClient(&http.Client{
					Transport: answerTransport{err: tt.transport},
				})}
			case tt.status != 0:
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tt.status)
					_, err := io.WriteString(w, cmp.Or(tt.body, "{}"))
					assert.NoError(t, err)
				}))
				t.Cleanup(server.Close)

				opts = []option.ClientOption{option.WithEndpoint(server.URL + "/"), option.WithoutAuthentication()}
			default:
				server := pstest.NewServer()

				t.Cleanup(func() { assert.NoError(t, server.Close()) })

				if tt.topic {
					_, err := server.GServer.CreateTopic(t.Context(), &pubsubpb.Topic{Name: pubsubTopicName})
					require.NoError(t, err)
				}

				opts = []option.ClientOption{
					option.WithEndpoint(server.Addr), option.WithoutAuthentication(),
					option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
				}

				if tt.call != nil {
					opts = append(opts, option.WithGRPCDialOption(grpc.WithChainUnaryInterceptor(
						func(context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker,
							...grpc.CallOption,
						) error {
							return tt.call
						})))
				}
			}

			check, err := runCheck(t, tt.entry, &events.Builder{Seams: &events.ClientSeams{GoogleOptions: opts}}, nil)

			assert.Equal(t, tt.wantEndpoint, check.Endpoint)
			assertClass(t, tt.wantClass, err)

			if tt.wantDetail != "" {
				assert.Equal(t, tt.wantDetail, connectcheck.Detail(err))
			}
		})
	}
}

// closingListener is a broker that is not one: it closes every connection. The test owns it.
func closingListener(t *testing.T) string {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			assert.NoError(t, conn.Close())
		}
	}()

	t.Cleanup(func() {
		assert.NoError(t, listener.Close())
		<-done
	})

	return listener.Addr().String()
}

// The kafka check connects to the brokers as the producer does, and records a span of it.
func TestBuilder_Exporters_Check_Kafka(t *testing.T) {
	t.Parallel()

	apiVersions := func(t *testing.T) sarama.MockResponse {
		t.Helper()

		return sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: 3, MaxVersion: 5}, {ApiKey: 17, MaxVersion: 1}, {ApiKey: 18, MaxVersion: 3},
			{ApiKey: 36, MaxVersion: 1},
		})
	}

	tests := []struct {
		name       string
		extra      string
		wantClass  connectcheck.Class
		wantStatus string
		up         bool
		badLogin   bool
	}{
		{name: "up", up: true, wantStatus: "Unset"},
		{name: "down", wantClass: connectcheck.ClassOther, wantStatus: spanFailed},
		{
			name: "down, metadata not full", extra: ", metadata: {full: false}",
			wantClass: connectcheck.ClassOther, wantStatus: spanFailed,
		},
		{
			name: "wrong password", badLogin: true, wantClass: connectcheck.ClassAuth, wantStatus: spanFailed,
			extra: ", net: {sasl: {enable: true, mechanism: PLAIN, user: u, password: {fromEnv: AK}}}",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var address string

			if tt.up || tt.badLogin {
				broker := sarama.NewMockBroker(t, 1)
				address = broker.Addr()
				handlers := map[string]sarama.MockResponse{
					"ApiVersionsRequest": apiVersions(t),
					"MetadataRequest":    sarama.NewMockMetadataResponse(t).SetBroker(address, broker.BrokerID()),
				}

				if tt.badLogin {
					handlers["SaslHandshakeRequest"] = sarama.NewMockSaslHandshakeResponse(t).
						SetEnabledMechanisms([]string{sarama.SASLTypePlaintext})
					handlers["SaslAuthenticateRequest"] = sarama.NewMockSaslAuthenticateResponse(t).
						SetError(sarama.ErrSASLAuthenticationFailed)
				}

				broker.SetHandlerByMap(handlers)
				t.Cleanup(broker.Close)
			} else {
				address = closingListener(t)
			}

			recorder := tracetest.NewSpanRecorder()
			traced := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			check, err := runCheck(
				t,
				"{kind: kafka, kafka: {topic: t, version: '2.0.0', addresses: ['"+address+"']"+tt.extra+"}}",
				&events.Builder{},
				nil,
				connection.WithTracing(tracing.New(traced, nil, nil)),
			)

			assert.Equal(t, ownCheckName, check.Connection)
			assert.Equal(t, address, check.Endpoint)
			assertClass(t, tt.wantClass, err)

			spans := recorder.Ended()
			require.Len(t, spans, 1)
			assert.Equal(t, "exporter kafka connect", spans[0].Name())
			assert.Equal(t, trace.SpanKindClient, spans[0].SpanKind())
			assert.False(t, spans[0].Parent().IsValid())
			assert.Equal(t, tt.wantStatus, spans[0].Status().Code.String())
		})
	}
}
