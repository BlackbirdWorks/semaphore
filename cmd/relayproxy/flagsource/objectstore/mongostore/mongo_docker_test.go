//go:build docker

package mongostore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

func TestMongoStore_RealServer_Explore(t *testing.T) {
	server := startMongo(t)

	server.insert(t, "goff", bson.M{"flag": "b", "variations": bson.M{"on": true}, "n": int32(3), "when": primitive.NewDateTimeFromTime(timeFixed())},
		bson.M{"flag": "a", "defaultRule": bson.M{"variation": "on"}})

	reader := server.createUser(t, "reader", "reader-pw", readRole())
	store := server.store(t, reader, nil)

	obj, err := read(t.Context(), store, "goff.json", "")
	require.NoError(t, err)
	t.Log(string(obj.Bytes))

	_, err = read(t.Context(), store, "missing.json", "")
	t.Log("missing:", err)

	bad := server.store(t, userURI(server.host, "reader", "wrong", flagsDB), nil)
	_, err = read(t.Context(), bad, "goff.json", "")
	t.Logf("wrong password: %v", err)
	var fe *objectstore.FetchError
	if assert.ErrorAs(t, err, &fe) {
		t.Logf("%+v", fe)
	}
}
