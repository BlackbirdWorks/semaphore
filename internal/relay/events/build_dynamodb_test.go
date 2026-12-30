package events_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const dynamoConnections = `version: 2
connections:
  ddb:
    type: dynamodb
    region: eu-west-1
    endpoint: http://127.0.0.1:1
    timeouts: {request: 1s}
    retry: {maxAttempts: 1}
    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}
  kvconn: {type: valkey, addresses: ["127.0.0.1:2"]}
`

// refusingTransport fails every request with err and touches no network.
type refusingTransport struct{ err error }

// stallingTransport never answers: the call ends only when its context does.
type stallingTransport struct{}

// dynamoEnv is the environment of the secrets of the connection.
func dynamoEnv() map[string]string {
	return map[string]string{"AK": testsecret.Decode("QUtJQUVYQU1QTEVLRVk="), "SK": "s3cret-dynamo-key-value"}
}

func TestBuilder_DynamoDBExporter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		body       string
		wantTable  string
		wantHourly time.Duration
		wantDaily  time.Duration
		wantLast   time.Duration
	}{
		{
			name:      "dynamodb defaults",
			body:      "{kind: dynamodb, connection: ddb, eventType: usage}",
			wantTable: dynamodbexporter.DefaultTable, wantHourly: 7 * 24 * time.Hour,
			wantDaily: 30 * 24 * time.Hour, wantLast: 365 * 24 * time.Hour,
		},
		{
			name: "dynamodb every setting",
			body: "{kind: dynamodb, connection: ddb, eventType: usage, tableName: acme-usage, " +
				"hourlyRetention: 12h, dailyRetention: 48h, lastUsedRetention: 0s}",
			wantTable: "acme-usage", wantHourly: 12 * time.Hour, wantDaily: 48 * time.Hour,
		},
		{
			name:      "dynamodb hourly buckets off",
			body:      "{kind: dynamodb, connection: ddb, eventType: usage, hourlyBuckets: false}",
			wantTable: dynamodbexporter.DefaultTable, wantDaily: 30 * 24 * time.Hour, wantLast: 365 * 24 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, dynamoConnections+"exporters:\n  e: "+tt.body+"\n", dynamoEnv())
			fac := connectionFactory(t, cfg, opts)

			built, err := events.Builder{Factory: fac, Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			got := inner[*dynamodbexporter.Exporter](t, &built[0])
			assert.Equal(t, tt.wantTable, got.Table)
			assert.Equal(t, tt.wantHourly, got.HourlyRetention)
			assert.Equal(t, tt.wantDaily, got.DailyRetention)
			assert.Equal(t, tt.wantLast, got.LastUsedRetention)
			assert.Equal(t, events.EventTypeUsage, built[0].EventType)
			assert.Equal(t, bootstrap.ExporterDynamoDB, built[0].Kind)
			assert.Same(t, got, built[0].Closer, "the final flush of the counts is the close of the exporter")
			assert.NotNil(t, built[0].Usage, "the entry reads what it writes")

			client, err := fac.DynamoDB(t.Context(), connDDB)
			require.NoError(t, err)
			assert.Same(t, client, got.Client, "the one client of the connection")
		})
	}
}

func TestBuilder_DynamoDBExporter_Timeout(t *testing.T) {
	t.Parallel()

	const (
		withRequest = "    timeouts: {request: 1s}\n"
		// the bootstrap gives a connection with no request timeout this one, so the exporter always gets a bound
		defaultRequest = 30 * time.Second
	)

	tests := []struct {
		name        string
		connections string
		want        time.Duration
	}{
		{name: "timeouts.request of the connection", connections: dynamoConnections, want: time.Second},
		{
			name:        "no timeouts: the default of the connection",
			connections: strings.Replace(dynamoConnections, withRequest, "", 1), want: defaultRequest,
		},
		{
			name:        "timeouts with no request: the default of the connection",
			connections: strings.Replace(dynamoConnections, withRequest, "    timeouts: {}\n", 1), want: defaultRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.NotEmpty(t, tt.connections)

			cfg, opts := parseDoc(
				t,
				tt.connections+"exporters:\n  e: {kind: dynamodb, connection: ddb, eventType: usage}\n",
				dynamoEnv(),
			)

			built, err := events.Builder{Factory: connectionFactory(t, cfg, opts), Secrets: opts}.
				Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			assert.Equal(t, tt.want, inner[*dynamodbexporter.Exporter](t, &built[0]).Timeout)
		})
	}
}

func TestBuilder_DynamoDBExporter_Errors(t *testing.T) {
	t.Parallel()

	usageExp := func(change func(*bootstrap.Exporter)) bootstrap.Exporter {
		exp := bootstrap.Exporter{
			Kind:       bootstrap.ExporterDynamoDB,
			Connection: connDDB,
			EventType:  events.EventTypeUsage,
		}
		change(&exp)

		return exp
	}

	tests := []struct {
		name      string
		wantErr   error
		exp       bootstrap.Exporter
		noFactory bool
	}{
		{name: "feature event type", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.EventType = events.EventTypeFeature })},
		{name: "unknown connection", wantErr: events.ErrUnknownConnection,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Connection = "no-such-connection" })},
		{name: "connection of another type", wantErr: events.ErrWrongConnectionKind,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Connection = "kvconn" })},
		{name: "dynamodb both bucket kinds off", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.HourlyBuckets, e.DailyBuckets = new(false), new(false) })},
		{name: "a table name that is too short", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.TableName = "ab" })},
		{name: "a table name with a colon", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.TableName = "a:b" })},
		{name: "no connection factory", wantErr: events.ErrConnectionClient, noFactory: true,
			exp: usageExp(func(*bootstrap.Exporter) {})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, dynamoConnections+"exporters:\n  e: {kind: log}\n", dynamoEnv())
			specs := events.Specs{Connections: cfg.Connections, Exporters: map[string]bootstrap.Exporter{"e": tt.exp}}
			builder := events.Builder{Secrets: opts}

			if !tt.noFactory {
				builder.Factory = connectionFactory(t, cfg, opts)
			}

			_, err := builder.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func (r refusingTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, r.err }

func (stallingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	<-req.Context().Done()

	return nil, fmt.Errorf("stalled request: %w", req.Context().Err())
}

// Each call of the roll-up has the request timeout of the connection as its deadline: a stalled service ends the call
// (and so the round), though the loop context has none.
func TestBuilder_DynamoDBExporter_RollUpCallsAreBounded(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, dynamoConnections+
		"exporters:\n  e: {kind: dynamodb, connection: ddb, eventType: usage}\n", dynamoEnv())
	fac := connectionFactory(t, cfg, opts, connection.WithRoundTripper(stallingTransport{}))

	built, err := events.Builder{Factory: fac, Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	roller := inner[*dynamodbexporter.Exporter](t, &built[0]).Roller
	require.NotNil(t, roller)

	// the bound that the test itself has: a roller with no deadline of its own waits for this one
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	started := time.Now()
	_, err = roller.PeekMarkers(ctx, []store.BucketRef{{
		FlagSet: "s", Kind: store.Hour, Start: time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC),
	}})
	require.Error(t, err)
	require.NoError(t, ctx.Err(), "the call ended by its own deadline, not by the context of the test")
	assert.Less(t, time.Since(started), 15*time.Second)
}

// The identity follows the entry: another table is another exporter, and so is another connection (here another
// region). The build count of the connection (a rotated credential or a changed endpoint makes the factory build it
// again) is part of it, as for the other AWS kinds.
func TestBuilder_DynamoDBExporter_Identity(t *testing.T) {
	t.Parallel()

	build := func(connections, table string) string {
		cfg, opts := parseDoc(t, connections+
			"exporters:\n  e: {kind: dynamodb, connection: ddb, eventType: usage, tableName: "+table+"}\n", dynamoEnv())

		built, err := events.Builder{Factory: connectionFactory(t, cfg, opts), Secrets: opts}.
			Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return built[0].Identity
	}

	same := build(dynamoConnections, "table-a")
	assert.Equal(t, same, build(dynamoConnections, "table-a"), "the same entry is the same exporter")
	assert.NotEqual(t, same, build(dynamoConnections, "table-b"), "another table is another exporter")
	assert.NotEqual(t, same, build(strings.Replace(dynamoConnections, "eu-west-1", "us-east-1", 1), "table-a"),
		"another connection is another exporter")
}

// Building never calls the endpoint; the flush fails with the class of the failure, with no address and no secret.
func TestBuilder_DynamoDBExporter_UnreachableEndpoint(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, dynamoConnections+
		"exporters:\n  e: {kind: dynamodb, connection: ddb, eventType: usage}\n", dynamoEnv())

	// The endpoint is down by a transport that refuses at once, as a refused connection does: a real dial races the
	// one second request timeout of the connection on a loaded machine, and the end of the context then wins.
	// The error has the shape of a real refused dial: the operation, the address of the endpoint, ECONNREFUSED. The
	// address is what the assertions below look for, so a mapping that leaked it would fail them.
	refuse := refusingTransport{err: &net.OpError{
		Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, Err: syscall.ECONNREFUSED,
	}}
	require.Contains(t, refuse.err.Error(), unreachableHost, "the refused dial names the endpoint")
	fac := connectionFactory(t, cfg, opts, connection.WithRoundTripper(refuse))

	built, err := events.Builder{Factory: fac, Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err, "an endpoint that is down does not stop the build")

	used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	logger, logs := slogutil.NewObserver(-8)

	// the batch is counted: Export returns nil, the failure is logged by class only, the counts wait for the next flush
	err = built[0].Config.Exporter.Export(logctx.With(t.Context(), logger),
		[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "f",
			Count:       1,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		})})
	require.NoError(t, err)

	lines := logs.FilterMessageSnippet("could not write some counts")
	require.Equal(t, 1, lines.Len())
	assert.Contains(t, fmt.Sprint(lines.All()[0].ContextMap()), store.ErrUnavailable.Error())

	for _, secret := range []string{
		unreachableHost, "s3cret-dynamo-key-value", testsecret.Decode("QUtJQUVYQU1QTEVLRVk="), usageTableName,
	} {
		assert.NotContains(t, fmt.Sprint(lines.All()[0].Message, lines.All()[0].ContextMap()), secret)
	}
}

// The table-name rule exists in the bootstrap and the exporter (storename.ValidDynamoTable) and, because the public
// usage packages cannot import internal ones, as a copy in the reader adapter: one list of names runs through all of
// them and they must agree.
func TestDynamoTableName_AllCopiesAgree(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
	}{
		{name: "the default", in: dynamodbstore.DefaultTable},
		{name: "two characters", in: "ab"},
		{name: "three characters", in: "abc"},
		{name: "255 characters", in: strings.Repeat("a", 255)},
		{name: "256 characters", in: strings.Repeat("a", 256)},
		{name: "underscore", in: "a_b"},
		{name: "hyphen", in: "a-b"},
		{name: "dot", in: "a.b"},
		{name: "digits and capitals", in: "T4b1e9"},
		{name: "a space", in: "a b"},
		{name: "a slash", in: "a/b"},
		{name: "a hash", in: "a#b"},
		{name: "a colon", in: "a:b"},
		{name: "unicode letters", in: "tablé"},
		{name: "a unicode letter that is three bytes", in: "tab\u2603"},
		{name: "a newline", in: "ab\nc"},
		{name: "a NUL", in: "ab\x00"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := storename.ValidDynamoTable(tt.in)

			_, newErr := dynamodbstore.New((*dynamodb.Client)(nil), dynamodbstore.WithTable(tt.in))
			assert.Equal(t, want, newErr == nil, "the adapter")

			checkErr := dynamodbexporter.CheckTable(tt.in)
			assert.Equal(t, want, checkErr == nil, "the exporter")
		})
	}

	t.Run("empty takes the default in both", func(t *testing.T) {
		t.Parallel()

		_, err := dynamodbstore.New((*dynamodb.Client)(nil))
		require.NoError(t, err)
		require.NoError(t, dynamodbexporter.CheckTable(""))
	})
}

// The roll-up of closed usage buckets is on unless the entry says rollUp: false: the built exporter has a roller
// (and so runs the duty) or has none.
func TestBuilder_DynamoDBExporter_RollUp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		body       string
		wantRoller bool
	}{
		{name: "no rollUp setting: on", body: "{kind: dynamodb, connection: ddb, eventType: usage}", wantRoller: true},
		{
			name:       "rollUp true",
			body:       "{kind: dynamodb, connection: ddb, eventType: usage, rollUp: true}",
			wantRoller: true,
		},
		{name: "rollUp false: off", body: "{kind: dynamodb, connection: ddb, eventType: usage, rollUp: false}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, dynamoConnections+"exporters:\n  e: "+tt.body+"\n", dynamoEnv())

			built, err := events.Builder{Factory: connectionFactory(t, cfg, opts), Secrets: opts}.
				Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			got := inner[*dynamodbexporter.Exporter](t, &built[0])
			assert.Equal(t, tt.wantRoller, got.Roller != nil)
		})
	}
}
