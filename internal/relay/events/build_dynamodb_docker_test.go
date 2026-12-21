//go:build docker

package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	ddbTraceBound = 90 * time.Second
	ddbFlushSpan  = "exporter flush"
)

// The DynamoDB exporter that the relay builds writes through the client of the connection factory: a flush writes the
// counters and the last use to the table, and every call is a client span under the root span of the flush, none with
// the name of the table or a key.
func TestBuilder_DynamoDBExporter_WritesAndTraces(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	table := gopherstack.UniqueName(t, "wired")

	ctx, cancel := context.WithTimeout(t.Context(), ddbTraceBound)
	defer cancel()

	awsCfg := srv.MustAwsConfig(t)
	admin := dynamodb.NewFromConfig(awsCfg)

	_, err := admin.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(table), BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String(dynamoschema.AttrPK), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(dynamoschema.AttrSK), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(dynamoschema.AttrGPK), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(dynamoschema.AttrGSK), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String(dynamoschema.AttrPK), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(dynamoschema.AttrSK), KeyType: types.KeyTypeRange},
		},
		// the table of the user guide: the index of the last uses is part of what the wired exporter writes to
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String(dynamoschema.LastIndex),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String(dynamoschema.AttrGPK), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String(dynamoschema.AttrGSK), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}},
	})
	require.NoError(t, err)

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	cfg, opts := parseDoc(t, fmt.Sprintf(`version: 2
connections:
  ddb:
    type: dynamodb
    region: %s
    endpoint: %s
    retry: {maxAttempts: 10}
    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}
exporters:
  e: {kind: dynamodb, connection: ddb, eventType: usage, tableName: %s}
`, gopherstack.Region, srv.Endpoint, table),
		map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey})

	fac := connectionFactory(t, cfg, opts, connection.WithTracing(tracing.New(provider, nil, nil)))

	built, err := events.Builder{Secrets: opts, Factory: fac}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)

	//idioms:allow wallclock: usage event timestamp must fall within real retention window
	used := time.Now().UTC()
	flushCtx := logctx.With(ctx, slog.New(slog.DiscardHandler))

	require.NoError(t, built[0].Config.Exporter.Export(flushCtx,
		[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "secret-flag-key",
			Count:       3,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		})}))

	got, err := admin.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String(table), ConsistentRead: aws.Bool(true),
		KeyConditionExpression: aws.String("pk = :p"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":p": &types.AttributeValueMemberS{
				Value: dynamoschema.HourPK("s", used.Truncate(time.Hour), dynamoschema.Shard("secret-flag-key")),
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, got.Items, 1, "one item for the one writer")

	totals, ok := got.Items[0]["c"].(*types.AttributeValueMemberM)
	require.True(t, ok, "c is the map of the totals")

	count, ok := totals.Value["secret-flag-key"].(*types.AttributeValueMemberN)
	require.True(t, ok, "the total of the flag is a number")
	assert.Equal(t, "3", count.Value)

	var root sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == ddbFlushSpan {
			root = span
		}
	}

	require.NotNil(t, root, "the flush has a root span")

	clients := 0

	for _, span := range sink.Ended() {
		if span.SpanKind() == trace.SpanKindClient && strings.Contains(span.Name(), "UpdateItem") {
			clients++

			assert.Equal(t, root.SpanContext().TraceID(), span.SpanContext().TraceID(), "the trace of the flush")
			assert.Equal(
				t, root.SpanContext().SpanID(), span.Parent().SpanID(), "the client span is a child of the flush",
			)
		}

		assertNoSecrets(t, span, table)
	}

	assert.GreaterOrEqual(t, clients, 3, "a last use, an hourly and a daily bucket")
}

// assertNoSecrets checks that nothing of a span (name, attributes, events, status) holds the table or a flag key.
func assertNoSecrets(t *testing.T, span sdktrace.ReadOnlySpan, table string) {
	t.Helper()

	check := func(where, text string) {
		assert.NotContains(t, text, table, "the table name in %s of span %q", where, span.Name())
		assert.NotContains(t, text, "secret-flag-key", "a flag key in %s of span %q", where, span.Name())
	}

	check("the name", span.Name())
	check("the status", span.Status().Description)

	for _, kv := range span.Attributes() {
		check("attribute "+string(kv.Key), fmt.Sprint(kv.Value.AsInterface()))
	}

	for _, event := range span.Events() {
		check("an event name", event.Name)

		for _, kv := range event.Attributes {
			check("event attribute "+string(kv.Key), fmt.Sprint(kv.Value.AsInterface()))
		}
	}
}
