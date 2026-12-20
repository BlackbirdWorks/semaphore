package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// opsMongoEnv is the variable that holds the URI of the server.
const opsMongoEnv = "OPS_USAGE_MONGO_URI"

// opsMongoUsageRig is a relay whose only usage exporter is of kind mongodb, on the server at the URI.
func opsMongoUsageRig(tb testing.TB, uri string) *v2 {
	tb.Helper()

	// no request bound: the default applies (30s, bootstrap.DefaultRequestTimeout). The first read dials the server
	// inside that bound, and a tighter one (5s) was overrun on a loaded runner.
	return buildV2(tb, &v2Options{
		flags: loadtest.ManyFlagsYAML(3),
		connections: "  usagestore: {type: mongodb, uri: {fromEnv: " + opsMongoEnv +
			"}, database: usagedb}\n",
		secrets: bootstrap.LoadOptions{
			LookupEnv:          func(name string) (string, bool) { return uri, name == opsMongoEnv },
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
		usage: &usageOptions{
			now: usageEpoch,
			more: "  mongousage: {kind: mongodb, connection: usagestore, eventType: usage, keyPrefix: " +
				opsUsagePrefix + "}\n",
		},
	}, nil)
}

// TestUsageOps_MongoDown: a server that does not answer is a 503 whose body names no address, user or password.
func TestUsageOps_MongoDown(t *testing.T) {
	t.Parallel()

	rig := opsMongoUsageRig(
		t,
		"mongodb://mg-user7:"+testsecret.Decode(
			"bWctc2VjcmV0Nw==",
		)+"@mg-host7.invalid:27017/?serverSelectionTimeoutMS=300",
	)

	status, body := opsGet(t, rig.opsURL, opsUsageLast, adminKey)
	assert.Equal(t, http.StatusServiceUnavailable, status, body)

	for _, secret := range []string{"mg-host7", "mg-user7", "mg-secret7", "usagedb"} {
		assert.NotContains(t, body, secret)
	}
}
