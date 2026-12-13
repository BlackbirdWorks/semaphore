package relaycore_test

import (
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const (
	hostDynamo      = "ddb.test"
	dynamoEndpoint  = "https://" + hostDynamo
	dynamoTable     = "semaphore_flags"
	sevenDefinition = `{"variations":{"M":{"v":{"N":"7"}}},"defaultRule":{"M":{"variation":{"S":"v"}}}}`
)

func newDynamoMem() (*dynamofake.Server, *memhttp.Net) {
	srv := dynamofake.NewHandler()
	network := memhttp.New()
	network.Handle(hostDynamo, srv)

	return srv, network
}

func dynamoStore(network *memhttp.Net, extra func(*relaycore.Deps)) *flagStore {
	return &flagStore{
		bubble: true,
		tune: func(d *relaycore.Deps) {
			d.Connection = append(d.Connection, connection.WithRoundTripper(network))
			if extra != nil {
				extra(d)
			}
		},
	}
}

func dynamoSecrets() map[string]string {
	return map[string]string{"AK": dynamoAccessKey(), "SK": dynamoSecretKey()}
}

// A dynamodb connection is read through the AWS client of the connection factory: the table is the flag file of the
// flags section, and the core serves its flags.
func TestCore_FlagsSection_DynamoDB(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, network := newDynamoMem()
		srv.CreateFlagTable(dynamoTable)
		require.NoError(t, srv.PutFlag(dynamoTable, "flagtable", flagName, sevenDefinition, 1000))

		opts := secretOptions(dynamoSecrets())
		doc := "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: us-east-1\n    endpoint: " +
			dynamoEndpoint +
			"\n    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
			"flags:\n  sources:\n    - {connection: ddb, key: flagtable.json}\n" +
			"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

		harness := startFlags(t, doc, opts, dynamoStore(network, nil))
		harness.awaitGeneration(t, 1)
		harness.wantServes(t, "", flagruntime.RouteFlagSet, 7)

		requests := srv.Requests()
		require.NotEmpty(t, requests)
		assert.Equal(t, dynamoAccessKey(), requests[0].AccessKey)
		assert.Equal(t, dynamoTable, requests[0].Table)

		// the status shows how the file was read
		incremental := harness.core.Status().Incremental
		require.Len(t, incremental, 1)
		assert.Equal(t, "ddb", incremental[0].Connection)
		require.Len(t, incremental[0].Files, 1)
		assert.Equal(t, "flagtable", incremental[0].Files[0].File)
		assert.Equal(t, 1, incremental[0].Files[0].FullReads)
	})
}

// The files of the flags section load on their own: while the table cannot be read, the change of the other file is
// served and the table keeps its last good flags; when the table can be read again its flags are served as they are.
func TestCore_FlagsSection_DynamoDBFailureHoldsNothing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, network := newDynamoMem()
		srv.CreateFlagTable(dynamoTable)
		require.NoError(t, srv.PutFlag(dynamoTable, "flagtable", "other", sevenDefinition, 1000))
		srv.RequireAccessKey(dynamoAccessKey())

		dir := t.TempDir()
		put := filePut(t, dir)
		put("flags/a.yaml", flagsYAML(1))

		opts := secretOptions(dynamoSecrets())
		doc := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n  ddb:\n    type: dynamodb\n" +
			"    region: us-east-1\n    endpoint: " + dynamoEndpoint + "\n    retry: {maxAttempts: 1}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
			"flags:\n  sources:\n    - {connection: ddb, key: flagtable.json}\n" +
			"    - {connection: src, key: flags/a.yaml}\n" +
			"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

		harness := startFlags(t, doc, opts, dynamoStore(network, nil))
		harness.awaitGeneration(t, 1)

		sect := &sectionRig{rig: harness}

		harness.wantServes(t, "", flagruntime.RouteFlagSet, 1)

		// the table is refused, the file changes: the change is served, the table keeps its last good flags
		srv.RequireAccessKey(testsecret.Decode("QUtJQU9USEVS"))
		put("flags/a.yaml", flagsYAML(2))
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		harness.wantServes(t, "", flagruntime.RouteFlagSet, 2)

		other, served := sect.flag("", "other")
		assert.True(t, served, "the table keeps its last good flags")
		assert.EqualValues(t, 7, other)

		// the table is readable again: nothing changes
		srv.RequireAccessKey(dynamoAccessKey())
		harness.poll(t)

		harness.wantServes(t, "", flagruntime.RouteFlagSet, 2)
	})
}

// timeouts.request is the deadline of one page of the table: a table that sends its headers and holds the body ends the
// round at that deadline, not after the default of 30 seconds.
func TestCore_FlagsSection_DynamoDBRequestTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, network := newDynamoMem()
		network.HandleStream(hostDynamo, srv)
		srv.CreateFlagTable(dynamoTable)
		require.NoError(t, srv.PutFlag(dynamoTable, "flagtable", flagName, `{}`, 1000))
		srv.StallFrom(1)

		opts := secretOptions(dynamoSecrets())
		doc := "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: us-east-1\n    endpoint: " +
			dynamoEndpoint + "\n    timeouts: {request: 200ms}\n    retry: {maxAttempts: 1}\n" +
			"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
			"flags:\n  sources:\n    - {connection: ddb, key: flagtable.json}\n" +
			"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

		harness := startFlags(t, doc, opts, dynamoStore(network, nil))

		<-srv.Reached(1)
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()

		status := harness.core.Status().FlagSources
		assert.Equal(t, uint64(1), status.Source.Failures)
		assert.Equal(t, 0, status.Data.Flags)
		assert.Len(t, srv.Requests(), 1)
	})
}

// The store of a connection that the core builds logs through the logger of the core, with the component of the
// store: the logger comes from the context the core builds its stores in.
func TestCore_FlagsSection_DynamoDBStoreLogsThroughTheCoreLogger(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, network := newDynamoMem()
		srv.CreateFlagTable(dynamoTable)
		require.NoError(t, srv.PutFlag(dynamoTable, "flagtable", flagName, sevenDefinition, 1000))
		require.NoError(t, srv.PutFlag(dynamoTable, "flagtable", "blob", `{"b":{"B":"AAEC"}}`, 1000))

		var logs syncBuffer

		opts := secretOptions(dynamoSecrets())
		doc := "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: us-east-1\n    endpoint: " +
			dynamoEndpoint +
			"\n    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
			"flags:\n  sources:\n    - {connection: ddb, key: flagtable.json}\n" +
			"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

		store := dynamoStore(network, func(deps *relaycore.Deps) {
			deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
		})
		harness := startFlags(t, doc, opts, store)
		harness.awaitGeneration(t, 1)

		assert.Contains(t, logs.String(), "dynamodb file: items whose definition JSON cannot hold are not read")
		assert.Contains(t, logs.String(), `"component":"dynamostore"`)
	})
}

const (
	retainFileA = "retain-a"
	retainFileB = "retain-b"
)

// A reload that drops a flag file of the flags section removes the state of that file from the status; a file that is
// added again starts with a full read.
func TestCore_Reload_DynamoDBRetainsTheFilesOfTheFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, network := newDynamoMem()
		srv.CreateFlagTable(dynamoTable)
		require.NoError(t, srv.PutFlag(dynamoTable, retainFileA, flagName, sevenDefinition, 1000))
		require.NoError(t, srv.PutFlag(dynamoTable, retainFileB, "other", sevenDefinition, 1000))

		opts := secretOptions(dynamoSecrets())
		doc := func(sources string) string {
			return "version: 2\nconnections:\n  ddb:\n    type: dynamodb\n    region: us-east-1\n    endpoint: " +
				dynamoEndpoint + "\n    retry: {maxAttempts: 1}\n" +
				"    credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}\n" +
				"flags:\n  sources:\n" + sources + "flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"
		}
		one := "    - {connection: ddb, key: " + retainFileA + ".json}\n"
		two := "    - {connection: ddb, key: " + retainFileB + ".json}\n"

		harness := startFlags(t, doc(one+two), opts, dynamoStore(network, nil))
		harness.awaitGeneration(t, 1)

		// files names the files of the status and the full reads of each
		files := func() map[string]int {
			incremental := harness.core.Status().Incremental
			require.Len(t, incremental, 1)

			out := map[string]int{}
			for _, file := range incremental[0].Files {
				out[file.File] = file.FullReads
			}

			return out
		}

		assert.Equal(t, map[string]int{retainFileA: 1, retainFileB: 1}, files())

		// the reload drops a file: it leaves the status at once
		require.NoError(t, harness.core.Reload(parse(t, doc(one), opts)))
		assert.Equal(t, map[string]int{retainFileA: 1}, files())

		// and the next pass does not read it again
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		assert.Equal(t, map[string]int{retainFileA: 1}, files())

		// the file comes back: its first read is a full read of a new state, the other file is not read in full again
		require.NoError(t, harness.core.Reload(parse(t, doc(one+two), opts)))
		harness.poll(t)
		harness.awaitGeneration(t, 3)

		assert.Equal(t, map[string]int{retainFileA: 1, retainFileB: 1}, files())
	})
}

func dynamoAccessKey() string {
	return testsecret.Decode("QUtJQVBMQU5URUQ=")
}

func dynamoSecretKey() string {
	return testsecret.Decode("cGxhbnRlZC1zZWNyZXQ=")
}
