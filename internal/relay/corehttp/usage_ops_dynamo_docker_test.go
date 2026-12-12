//go:build docker

package corehttp_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const opsDynamoBound = 90 * time.Second

// opsDynamoUsageTable starts an emulator, makes the table of the user guide, writes the usage with the DynamoDB
// exporter and returns the endpoint and the name of the table.
func opsDynamoUsageTable(tb testing.TB) (string, string) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), opsDynamoBound)
	defer cancel()

	srv, err := gopherstack.StartIsolated(ctx)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = srv.Terminate() })

	// The exporter sends its items from parallel workers on this one client. The emulator drops connections now and
	// then; each retry of a dropped connection takes 14 tokens from the retry quota of the SDK client (500), so on a
	// loaded machine the quota runs out and a request fails with "retry quota exceeded" before its attempts are used.
	// The quota is off for that reason, as in newTable of exporter/dynamodbexporter/docker_test.go.
	client := dynamodb.New(dynamodb.Options{
		Region: gopherstack.Region, BaseEndpoint: aws.String(srv.Endpoint),
		Retryer: retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = 10
			o.RateLimiter = ratelimit.None
		}),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: gopherstack.AccessKey, SecretAccessKey: gopherstack.SecretKey}, nil
		}),
	})

	name := "ops-usage-table"
	attribute := func(attr string) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: types.ScalarAttributeTypeS}
	}
	key := func(attr string, kind types.KeyType) types.KeySchemaElement {
		return types.KeySchemaElement{AttributeName: aws.String(attr), KeyType: kind}
	}

	_, err = client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(name), BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			attribute(dynamoschema.AttrPK), attribute(dynamoschema.AttrSK),
			attribute(dynamoschema.AttrGPK), attribute(dynamoschema.AttrGSK),
		},
		KeySchema: []types.KeySchemaElement{
			key(dynamoschema.AttrPK, types.KeyTypeHash), key(dynamoschema.AttrSK, types.KeyTypeRange),
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String(dynamoschema.LastIndex),
			KeySchema: []types.KeySchemaElement{
				key(dynamoschema.AttrGPK, types.KeyTypeHash), key(dynamoschema.AttrGSK, types.KeyTypeRange),
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}},
	})
	require.NoError(tb, err)

	exp := &dynamodbexporter.Exporter{
		Client: client, Table: name, Timeout: opsDynamoBound, Now: usageEpoch,
		HourlyRetention: usagefold.DefaultHourlyRetention, DailyRetention: usagefold.DefaultDailyRetention,
		LastUsedRetention: usagefold.DefaultLastUsedRetention,
	}

	record := func(flag string, count int64, used time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(setName, flag, count, used, used.Add(-time.Minute), used)
	}

	hour := usageEpoch().Add(-time.Hour)

	require.NoError(tb, exp.Export(ctx, []exporter.ExportableEvent{
		record("flag-0", 5, hour),
		record("flag-1", 3, hour.Add(30*time.Minute)),
		record("flag-0", 2, hour.Add(time.Hour-time.Second)),
	}))

	return srv.Endpoint, name
}

// TestUsageOps_DynamoDBExporter: the usage routes answer for a flag set whose only usage exporter is of kind dynamodb,
// with the same JSON as for the other kinds, from items that the exporter wrote.
func TestUsageOps_DynamoDBExporter(t *testing.T) {
	t.Parallel()

	endpoint, table := opsDynamoUsageTable(t)
	rig := opsDynamoUsageRig(t, endpoint, gopherstack.Region, gopherstack.AccessKey, gopherstack.SecretKey, table)

	tests := []struct {
		name string
		path string
		want string
	}{
		{
			name: opsTotals, path: opsUsageFlags + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7,"flag-1":3},` +
				`"flagSet":"tenant","exporter":"dynamousage","resolution":"hour","partial":false}`,
		},
		{
			name: "one flag counted", path: opsUsageFlag + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7},` +
				`"flagSet":"tenant","exporter":"dynamousage","resolution":"hour","partial":false}`,
		},
		{
			name: "two flags last used", path: opsUsageLast + "?keys=flag-0&keys=flag-2",
			want: `{"lastUsed":{"flag-0":"{lastA}"},"flagSet":"tenant","exporter":"dynamousage"}`,
		},
		{
			name: "unused flags since", path: opsUsageUnused + "?since=" + opsInstant(0),
			want: `{"since":"{mid}","horizon":"{horizon}","flagSet":"tenant","exporter":"dynamousage",` +
				`"neverUsed":["flag-2"],"flags":[{"lastUsed":"{lastB}","flag":"flag-1"},` +
				`{"lastUsed":"{lastA}","flag":"flag-0"}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, body := opsGet(t, rig.opsURL, tt.path, adminKey)
			assert.Equal(t, http.StatusOK, status, body)
			assert.JSONEq(t, opsAnswer(tt.want), body)
		})
	}
}
