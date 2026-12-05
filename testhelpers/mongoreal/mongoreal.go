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
		opts = append(opts, mongodb.WithReplicaSet(replicaSetName))
	}

	ctr, err := mongodb.Run(tb.Context(), Image, opts...)
	testcontainers.CleanupContainer(tb, ctr)
	require.NoError(tb, err)

	host, err := ctr.Endpoint(tb.Context(), "")
	require.NoError(tb, err)

	uri := "mongodb://" + host + "/?directConnection=true"

	admin, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(tb.Context())) })

	return &Server{Admin: admin, URI: uri}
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
