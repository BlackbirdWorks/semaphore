// Package mongoreal starts a real MongoDB server in a container for the docker tests of the MongoDB flag source and
// segment store: a standalone server, or a single-node replica set (which serves change streams). The container is
// removed when the test ends.
package mongoreal

import (
	"context"
	"crypto/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	// Image is the server that the tests run against.
	Image = "mongo:9"

	replicaSetName = "rs0"

	primaryTimeout = time.Minute
	primaryPoll    = 100 * time.Millisecond
)

// Server is a MongoDB server in a container, started without authentication.
type Server struct {
	// Admin is a client of the server.
	Admin *mongo.Client
	// URI is the connection string of the server: a direct connection, so that a replica set answers at the address
	// of the container and not at the name that it knows itself by.
	URI string
}

// Start starts the server: a single-node replica set when replicaSet is true, a standalone server otherwise. prefix
// starts the name of the container.
func Start(tb testing.TB, prefix string, replicaSet bool) *Server {
	tb.Helper()

	opts := []testcontainers.ContainerCustomizer{
		testcontainers.WithName(prefix + "-" + strconv.Itoa(os.Getpid()) + "-" + strings.ToLower(rand.Text()[:8])),
	}

	if replicaSet {
		// Not mongodb.WithReplicaSet: its hook runs mongosh in the container right after the start, while the image
		// entrypoint still chowns /data/db, and mongosh's lock file under /data/db/.mongodb vanishes mid-chown (exit 1).
		// The set is initiated below from this process instead.
		opts = append(opts, testcontainers.WithCmdArgs("--replSet", replicaSetName))
	}

	ctr, err := mongodb.Run(tb.Context(), Image, opts...)
	testcontainers.CleanupContainer(tb, ctr)
	require.NoError(tb, err)

	host, err := ctr.Endpoint(tb.Context(), "")
	require.NoError(tb, err)

	uri := "mongodb://" + host + "/?directConnection=true"

	admin, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(tb, err)
	//nolint:errcheck // best-effort close in test fake/helper
	tb.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(tb.Context())) })

	if replicaSet {
		address, ipErr := ctr.ContainerIP(tb.Context())
		require.NoError(tb, ipErr)

		initiateReplicaSet(tb, admin, address)
	}

	return &Server{Admin: admin, URI: uri}
}

// initiateReplicaSet makes the server a single-node replica set whose member is at address, and returns once it is the
// writable primary.
func initiateReplicaSet(tb testing.TB, admin *mongo.Client, address string) {
	tb.Helper()

	adminDB := admin.Database("admin")
	config := bson.D{
		{Key: "_id", Value: replicaSetName},
		{Key: "members", Value: bson.A{bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: address + ":27017"}}}},
	}
	require.NoError(tb, adminDB.RunCommand(tb.Context(), bson.D{{Key: "replSetInitiate", Value: config}}).Err())

	require.Eventually(tb, func() bool {
		var hello struct {
			Primary bool `bson:"isWritablePrimary"`
		}

		return adminDB.RunCommand(tb.Context(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello) == nil && hello.Primary
	}, primaryTimeout, primaryPoll, "replica set primary")
}

// Version is the version of the server.
func (s *Server) Version(tb testing.TB) string {
	tb.Helper()

	var info struct {
		Version string `bson:"version"`
	}

	require.NoError(tb, s.Admin.Database("admin").RunCommand(tb.Context(), bson.D{{Key: "buildInfo", Value: 1}}).
		Decode(&info))

	return info.Version
}

// KillSessions ends every session of the server, and with them the cursors of the open change streams: the way a
// stream is cut by the server without a failure of the network.
func (s *Server) KillSessions(tb testing.TB) {
	tb.Helper()

	err := s.Admin.Database("admin").RunCommand(tb.Context(), bson.D{{Key: "killAllSessions", Value: bson.A{}}}).Err()
	require.NoError(tb, err, "killAllSessions on "+Image)
}
