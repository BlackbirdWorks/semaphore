package corehttp_test

import (
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// opsPostgresEnv is the variable that holds the URI of the database.
const opsPostgresEnv = "OPS_USAGE_PG_URI"

// opsPostgresUsageRig is a relay whose only usage exporter is of kind postgresql, on the database at the URI.
func opsPostgresUsageRig(tb testing.TB, uri string) *v2 {
	tb.Helper()

	return buildV2(tb, &v2Options{
		flags:       loadtest.ManyFlagsYAML(3),
		connections: "  usagestore: {type: postgresql, uri: {fromEnv: " + opsPostgresEnv + "}, timeouts: {request: 5s}}\n",
		secrets: bootstrap.LoadOptions{
			LookupEnv: func(name string) (string, bool) { return uri, name == opsPostgresEnv },
		},
		usage: &usageOptions{
			now: usageEpoch,
			more: "  pgusage: {kind: postgresql, connection: usagestore, eventType: usage, tableName: " +
				opsUsagePrefix + "}\n",
		},
	}, nil)
}

// TestUsageOps_PostgresDown: a database that does not answer is a 503 whose body names no address, user or password.
func TestUsageOps_PostgresDown(t *testing.T) {
	t.Parallel()

	// an address that nothing listens on: the port of a listener that is closed
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gone := listener.Addr().String()
	host, _, err := net.SplitHostPort(gone)
	require.NoError(t, err)
	require.NoError(t, listener.Close())

	rig := opsPostgresUsageRig(
		t,
		"postgres://pg-user7:"+testsecret.Decode(
			"cGctc2VjcmV0Nw==",
		)+"@"+gone+"/pgdb7?sslmode=disable&connect_timeout=1",
	)

	status, body := opsGet(t, rig.opsURL, opsUsageLast, adminKey)
	assert.Equal(t, http.StatusServiceUnavailable, status, body)

	for _, secret := range []string{host, "pg-user7", "pg-secret7", "pgdb7"} {
		assert.NotContains(t, body, secret)
	}
}
