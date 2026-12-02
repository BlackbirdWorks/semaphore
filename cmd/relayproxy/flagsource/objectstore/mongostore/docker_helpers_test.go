//go:build docker

package mongostore_test

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

const (
	mongoImage   = "mongo:7.0"
	rootUser     = "root"
	rootPassword = "root-" + "planted-secret-1"
	// flagsDB is the database of the tests: every user is created in it, so authSource is flagsDB.
	flagsDB = "flags"
)

// realMongo is a MongoDB server in a container, started with authentication.
type realMongo struct {
	admin *mongo.Client
	host  string
}

// startMongo starts the server and returns a client with the root user. The container is removed when the test ends.
func startMongo(t *testing.T) *realMongo {
	t.Helper()

	ctr, err := mongodb.Run(t.Context(), mongoImage, mongodb.WithUsername(rootUser), mongodb.WithPassword(rootPassword))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)

	host, err := ctr.Endpoint(t.Context(), "")
	require.NoError(t, err)

	admin, err := mongo.Connect(t.Context(), options.Client().ApplyURI(userURI(host, rootUser, rootPassword, "admin")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(t.Context())) })

	return &realMongo{admin: admin, host: host}
}

// userURI is the connection string of a user whose account is in the database authSource.
func userURI(host, user, password, authSource string) string {
	return "mongodb://" + url.UserPassword(user, password).String() + "@" + host + "/?authSource=" + authSource
}

// run runs one command of the admin client on a database.
func (m *realMongo) run(t *testing.T, database string, command bson.D) {
	t.Helper()

	require.NoError(t, m.admin.Database(database).RunCommand(t.Context(), command).Err())
}

// createUser creates a user in flagsDB with the roles, and returns its connection string.
func (m *realMongo) createUser(t *testing.T, user, password string, roles bson.A) string {
	t.Helper()

	m.run(t, flagsDB, bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: password}, {Key: "roles", Value: roles}})

	return userURI(m.host, user, password, flagsDB)
}

// insert adds the documents to the collection of flagsDB.
func (m *realMongo) insert(t *testing.T, collection string, docs ...any) {
	t.Helper()

	_, err := m.admin.Database(flagsDB).Collection(collection).InsertMany(t.Context(), docs)
	require.NoError(t, err)
}

// store builds a store on the uri, closed when the test ends.
func (m *realMongo) store(t *testing.T, uri string, mod func(*mongostore.Config)) *mongostore.Store {
	t.Helper()

	cfg := &mongostore.Config{URI: storekit.NewSecret(uri), Database: flagsDB}
	if mod != nil {
		mod(cfg)
	}

	store, err := mongostore.New(cfg)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close()) })

	return store
}

func readRole() bson.A {
	return bson.A{bson.D{{Key: "role", Value: "read"}, {Key: "db", Value: flagsDB}}}
}

func (m *realMongo) String() string { return fmt.Sprintf("mongo(%s)", m.host) }
