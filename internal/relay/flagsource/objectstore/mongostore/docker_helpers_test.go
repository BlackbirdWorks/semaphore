//go:build docker

package mongostore_test

import (
	"context"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	mongoImage = "mongo:9"
	rootUser   = "root"
)

// realMongo is a MongoDB server in a container, started with authentication.
type realMongo struct {
	admin *mongo.Client
	host  string
}

// startMongo starts the server and returns a client with the root user. The container is removed when the test ends.
func startMongo(t *testing.T) *realMongo {
	t.Helper()

	ctr, err := mongodb.Run(
		t.Context(),
		mongoImage,
		mongodb.WithUsername(rootUser),
		mongodb.WithPassword(rootPassword()),
	)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)

	host, err := ctr.Endpoint(t.Context(), "")
	require.NoError(t, err)

	admin, err := mongo.Connect(options.Client().ApplyURI(userURI(host, rootUser, rootPassword(), "admin")))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(t.Context())) })

	return &realMongo{admin: admin, host: host}
}

// userURI is the connection string of a user whose account is in the database authSource.
func userURI(host, user, password, authSource string) string {
	return "mongodb://" + url.UserPassword(user, password).String() + "@" + host + "/?authSource=" + authSource
}

// run runs one command of the admin client on the database of the tests.
func (m *realMongo) run(t *testing.T, command bson.D) {
	t.Helper()

	require.NoError(t, m.admin.Database(database).RunCommand(t.Context(), command).Err())
}

// createUser creates a user in database with the roles, and returns its connection string.
func (m *realMongo) createUser(t *testing.T, user, password string, roles bson.A) string {
	t.Helper()

	m.run(t, bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: password}, {Key: rolesField, Value: roles}})

	return userURI(m.host, user, password, database)
}

// insert adds the documents to the collection of database.
func (m *realMongo) insert(t *testing.T, collection string, docs ...any) {
	t.Helper()

	_, err := m.admin.Database(database).Collection(collection).InsertMany(t.Context(), docs)
	require.NoError(t, err)
}

// readRole is the built-in role that reads every collection of the database of the tests.
func readRole() bson.A {
	return bson.A{bson.D{{Key: fieldRole, Value: "read"}, {Key: "db", Value: database}}}
}

func rootPassword() string {
	return testsecret.Decode("cm9vdC0=") + "planted-secret-1"
}
