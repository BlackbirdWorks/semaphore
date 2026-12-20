package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// opsDynamoUsageRig is a relay whose only usage exporter is of kind dynamodb, on the endpoint, with the table of the
// entry named in tableName. A read of a whole flag set is 257 calls for each bucket (one for each of the 256 shards of
// the packed counters and one for the shared items of earlier versions). The connection keeps the product request
// timeout (30 seconds): the read of two buckets (514 calls, 32 at once) takes about 0.13 seconds on an idle emulator.
func opsDynamoUsageRig(tb testing.TB, endpoint, region, accessKey, secretKey, tableName string) *v2 {
	tb.Helper()

	env := map[string]string{"OPS_USAGE_DDB_AK": accessKey, "OPS_USAGE_DDB_SK": secretKey}

	return buildV2(tb, &v2Options{
		flags: loadtest.ManyFlagsYAML(3),
		connections: "  usagestore:\n    type: dynamodb\n    region: " + region + "\n    endpoint: " + endpoint + "\n" +
			"    retry: {maxAttempts: 10}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: OPS_USAGE_DDB_AK}, " +
			"secretAccessKey: {fromEnv: OPS_USAGE_DDB_SK}}\n",
		secrets: bootstrap.LoadOptions{
			LookupEnv: func(name string) (string, bool) {
				value, ok := env[name]

				return value, ok
			},
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
		usage: &usageOptions{
			now: usageEpoch,
			more: "  dynamousage: {kind: dynamodb, connection: usagestore, eventType: usage, tableName: " +
				tableName + "}\n",
		},
	}, nil)
}

// TestUsageOps_DynamoDown: a service that does not answer is a 503 whose body names no address, key or table.
func TestUsageOps_DynamoDown(t *testing.T) {
	t.Parallel()

	rig := opsDynamoUsageRig(
		t,
		"http://ddb-host7.invalid:8000",
		"eu-west-1",
		"AKIAddbkey7",
		"ddb-secret7",
		"ddb-table7",
	)

	status, body := opsGet(t, rig.opsURL, opsUsageLast, adminKey)
	assert.Equal(t, http.StatusServiceUnavailable, status, body)

	for _, secret := range []string{"ddb-host7", "AKIAddbkey7", "ddb-secret7", "ddb-table7"} {
		assert.NotContains(t, body, secret)
	}
}
