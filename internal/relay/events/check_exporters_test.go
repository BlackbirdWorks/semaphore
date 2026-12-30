package events_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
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
  pg: {type: postgresql, uri: {fromEnv: PGURI}}
  mg: {type: mongodb, uri: {fromEnv: MGURI}, database: d}
`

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

// pingDouble stands for the pool of postgresql and the client of mongodb: its ping ends with err.
type pingDouble struct{ err error }

func (p pingDouble) Ping(context.Context) error { return p.err }

func (pingDouble) Querier() postgresstore.QueryFunc { return nil }

func (pingDouble) Close() {}

type mongoDouble struct{ pingDouble }

func (mongoDouble) Find(context.Context, string, bson.D, *options.FindOptionsBuilder) (*mongo.Cursor, error) {
	return nil, errors.New("not used")
}

func (mongoDouble) Disconnect(context.Context) error { return nil }

func checkEnv() map[string]string {
	return map[string]string{
		"AK": testsecret.Decode("QUtJQUVYQU1QTEVLRVk="), "SK": "s3cret-check-key-value",
		"PGURI": "postgres://u@db.test:5433/d", "MGURI": "mongodb://db.test:27018/d",
		"AZ": "c2VjcmV0", "HOOK": "http://hooks.test/x",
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

func jsonError(status int, code string) answerTransport {
	return answerTransport{
		status: status, contentType: "application/x-amz-json-1.0", body: `{"__type":"` + code + `","message":"m"}`,
	}
}

// runCheck builds the one exporter of the entry and runs its check.
func runCheck(t *testing.T, entry string, builder events.Builder, transport http.RoundTripper) (*events.Check, error) {
	t.Helper()

	cfg, opts := parseDoc(t, checkConnections+"exporters:\n  e: "+entry+"\n", checkEnv())
	builder.Secrets = opts

	if transport != nil {
		builder.Factory = connectionFactory(t, cfg, opts, connection.WithRoundTripper(transport))
		builder.RoundTripper = transport
	} else {
		builder.Factory = connectionFactory(t, cfg, opts)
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

	return check, check.Run(t.Context())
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
	}{
		{
			name: "s3 up, write only", entry: s3Entry, transport: xmlError("AccessDenied"),
			wantConnection: "s3c", wantEndpoint: "s3://acme-events",
		},
		{
			name: "s3 down", entry: s3Entry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: "s3c", wantEndpoint: "s3://acme-events",
		},
		{
			name: "s3 wrong key", entry: s3Entry, transport: xmlError("InvalidAccessKeyId"),
			wantClass: connectcheck.ClassAuth, wantConnection: "s3c", wantEndpoint: "s3://acme-events",
		},
		{name: "kinesis up", entry: kinesisEntry, transport: okJSON, wantConnection: "kin", wantEndpoint: "st"},
		{
			name: "kinesis down", entry: kinesisEntry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: "kin", wantEndpoint: "st",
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
			wantConnection: "ddb", wantEndpoint: "semaphore_usage",
		},
		{
			name: "dynamodb no table", entry: ddbEntry,
			transport: jsonError(http.StatusBadRequest, "ResourceNotFoundException"),
			wantClass: connectcheck.ClassNotFound, wantConnection: "ddb", wantEndpoint: "semaphore_usage",
		},
		{
			name: "dynamodb down", entry: ddbEntry, transport: down, wantClass: connectcheck.ClassRefused,
			wantConnection: "ddb", wantEndpoint: "semaphore_usage",
		},
		{
			name: "azure up, write only", entry: azEntry,
			transport: answerTransport{
				status: http.StatusForbidden, header: "AuthorizationPermissionMismatch",
			},
			wantConnection: "exporters.e", wantEndpoint: "https://acc.blob.core.windows.net/c",
		},
		{
			name: "azure wrong key", entry: azEntry,
			transport:      answerTransport{status: http.StatusForbidden, header: "AuthenticationFailed"},
			wantClass:      connectcheck.ClassAuth,
			wantConnection: "exporters.e", wantEndpoint: "https://acc.blob.core.windows.net/c",
		},
		{
			name: "azure no container", entry: azEntry,
			transport:      answerTransport{status: http.StatusNotFound, header: "ContainerNotFound"},
			wantClass:      connectcheck.ClassNotFound,
			wantConnection: "exporters.e", wantEndpoint: "https://acc.blob.core.windows.net/c",
		},
		{
			name: "postgresql up", entry: "{kind: postgresql, connection: pg, eventType: usage}",
			wantConnection: "pg", wantEndpoint: "db.test:5433",
		},
		{
			name: "postgresql down", entry: "{kind: postgresql, connection: pg, eventType: usage}",
			ping: refusedDial(), wantClass: connectcheck.ClassRefused,
			wantConnection: "pg", wantEndpoint: "db.test:5433",
		},
		{
			name: "postgresql wrong password", entry: "{kind: postgresql, connection: pg, eventType: usage}",
			ping: &pgconn.PgError{Code: "28P01"}, wantClass: connectcheck.ClassAuth,
			wantConnection: "pg", wantEndpoint: "db.test:5433",
		},
		{
			name: "mongodb up", entry: "{kind: mongodb, connection: mg, eventType: usage}",
			wantConnection: "mg", wantEndpoint: "db.test:27018",
		},
		{
			name: "mongodb down", entry: "{kind: mongodb, connection: mg, eventType: usage}",
			ping: refusedDial(), wantClass: connectcheck.ClassRefused,
			wantConnection: "mg", wantEndpoint: "db.test:27018",
		},
		{
			name: "webhook", entry: "{kind: webhook, endpointUrl: {fromEnv: HOOK}}",
			wantConnection: "exporters.e", wantNotChecked: "a webhook has no call that delivers nothing",
		},
		{
			name: "file", entry: "{kind: file, outputDir: out}",
			wantConnection: "exporters.e", wantNotChecked: "it writes to the local disk and has no connection",
		},
		{
			name: "log", entry: "{kind: log}",
			wantConnection: "exporters.e",
			wantNotChecked: "it writes to the log of the relay and has no connection",
		},
		{
			name: "opentelemetry", entry: "{kind: opentelemetry}",
			wantConnection: "exporters.e",
			wantNotChecked: "it sends through the telemetry export of the relay, which reports its own state",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := events.Builder{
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

// The google cloud kinds check their bucket, topic or dataset, through a local server.
func TestBuilder_Exporters_Check_Google(t *testing.T) {
	t.Parallel()

	const (
		gcsEntry = "{kind: googleStorage, bucket: b}"
		bqEntry  = "{kind: bigquery, projectId: p, datasetId: d}"
		psEntry  = "{kind: pubsub, projectId: p, topic: t}"
	)

	tests := []struct {
		name         string
		entry        string
		wantClass    connectcheck.Class
		wantEndpoint string
		status       int
		topic        bool
	}{
		{name: "gcs up", entry: gcsEntry, status: http.StatusOK, wantEndpoint: "gs://b"},
		{name: "gcs up, write only", entry: gcsEntry, status: http.StatusForbidden, wantEndpoint: "gs://b"},
		{
			name: "gcs no bucket", entry: gcsEntry, status: http.StatusNotFound,
			wantClass: connectcheck.ClassNotFound, wantEndpoint: "gs://b",
		},
		{name: "bigquery up", entry: bqEntry, status: http.StatusOK, wantEndpoint: "p/d"},
		{
			name: "bigquery refused login", entry: bqEntry, status: http.StatusUnauthorized,
			wantClass: connectcheck.ClassAuth, wantEndpoint: "p/d",
		},
		{name: "pubsub up", entry: psEntry, topic: true, wantEndpoint: "projects/p/topics/t"},
		{
			name: "pubsub no topic", entry: psEntry, wantClass: connectcheck.ClassNotFound,
			wantEndpoint: "projects/p/topics/t",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var opts []option.ClientOption

			if tt.status != 0 {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tt.status)
					_, err := io.WriteString(w, "{}")
					assert.NoError(t, err)
				}))
				t.Cleanup(server.Close)

				opts = []option.ClientOption{option.WithEndpoint(server.URL + "/"), option.WithoutAuthentication()}
			} else {
				server := pstest.NewServer()
				t.Cleanup(func() { assert.NoError(t, server.Close()) })

				if tt.topic {
					_, err := server.GServer.CreateTopic(t.Context(), &pubsubpb.Topic{Name: "projects/p/topics/t"})
					require.NoError(t, err)
				}

				opts = []option.ClientOption{
					option.WithEndpoint(server.Addr), option.WithoutAuthentication(),
					option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
				}
			}

			check, err := runCheck(t, tt.entry, events.Builder{GoogleOptions: opts}, nil)

			assert.Equal(t, tt.wantEndpoint, check.Endpoint)
			assertClass(t, tt.wantClass, err)
		})
	}
}

// The kafka check connects to the brokers as the producer does.
func TestBuilder_Exporters_Check_Kafka(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantClass connectcheck.Class
		up        bool
	}{
		{name: "up", up: true},
		{name: "down", wantClass: connectcheck.ClassRefused},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := sarama.NewMockBroker(t, 1)
			address := broker.Addr()

			if tt.up {
				broker.SetHandlerByMap(map[string]sarama.MockResponse{
					"MetadataRequest": sarama.NewMockMetadataResponse(t).SetBroker(address, broker.BrokerID()),
				})
				t.Cleanup(broker.Close)
			} else {
				broker.Close()
			}

			check, err := runCheck(t,
				"{kind: kafka, kafka: {topic: t, version: '2.0.0', addresses: ['"+address+"']}}", events.Builder{}, nil)

			assert.Equal(t, "exporters.e", check.Connection)
			assert.Equal(t, address, check.Endpoint)
			assertClass(t, tt.wantClass, err)
		})
	}
}
