package relaycore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

// A dynamodb connection is read through the AWS client of the connection factory: the table is the flag file of the
// flags section, and the core serves its flags.
func TestCore_FlagsSection_DynamoDB(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.SetTable("flagtable", `{"flag":{"S":"`+flagName+`"},"variations":{"M":{"v":{"N":"7"}}},`+
		`"defaultRule":{"M":{"variation":{"S":"v"}}}}`)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL, "AK": "AKIAPLANTED", "SK": "planted-secret"})
	doc := "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: us-east-1\n    endpoint: " + srv.URL() +
		"\n    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
		"flags:\n  sources:\n    - {connection: ddb, key: flagtable.json}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	harness := startFlags(t, doc, opts, &flagStore{})
	harness.awaitGeneration(t, 1)

	got, route := harness.value("")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 7, got)

	requests := srv.Requests()
	require.NotEmpty(t, requests)
	assert.Equal(t, "AKIAPLANTED", requests[0].AccessKey)
	assert.Equal(t, "flagtable", requests[0].Table)
}

// The files of the flags section are one flag set and are loaded together: while the table cannot be read, the section
// keeps its previous state, the other files with it, until the table can be read again.
func TestCore_FlagsSection_DynamoDBHoldsTheSection(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.SetTable("flagtable", `{"flag":{"S":"other"},"variations":{"M":{"v":{"N":"7"}}},`+
		`"defaultRule":{"M":{"variation":{"S":"v"}}}}`)
	srv.RequireAccessKey("AKIAPLANTED")

	dir := t.TempDir()
	put := filePut(t, dir)
	put("flags/a.yaml", flagsYAML(1))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL, "AK": "AKIAPLANTED", "SK": "planted-secret"})
	doc := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n  ddb:\n    type: dynamodb\n" +
		"    region: us-east-1\n    endpoint: " + srv.URL() + "\n    retry: {maxAttempts: 1}\n" +
		"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
		"flags:\n  sources:\n    - {connection: ddb, key: flagtable.json}\n    - {connection: src, key: flags/a.yaml}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	harness := startFlags(t, doc, opts, &flagStore{})
	harness.awaitGeneration(t, 1)

	got, _ := harness.value("")
	assert.EqualValues(t, 1, got)

	// the table is refused, the file changes: the change is not served
	srv.RequireAccessKey("AKIAOTHER")
	put("flags/a.yaml", flagsYAML(2))
	harness.poll(t)

	got, _ = harness.value("")
	assert.EqualValues(t, 1, got, "the file waits for the table")

	// the table is readable again: the change is served
	srv.RequireAccessKey("AKIAPLANTED")
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("")
	assert.EqualValues(t, 2, got)
}
