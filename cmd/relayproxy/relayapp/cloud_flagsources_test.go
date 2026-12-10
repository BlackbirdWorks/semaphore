package relayapp_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// azureKeyEnv is the variable that holds the account key in the bootstrap files of the Azure tests.
const azureKeyEnv = "AZKEY"

const (
	cloudSecondKey = "22222222-2222-4222-8222-222222222222"
	gcsBucketName  = "flags"
)

// runCloudRelay starts the relay from a bootstrap file whose flag set files are in a bucket or a container, and walks
// the way of a user: flags served through OFREP, a changed flag file, a new flag set file with a flag file of its own,
// a removed flag set file (see remoteStore.keepsMissing). A change stream that was open before a change is told once,
// with the id of the new state.
func runCloudRelay(t *testing.T, remote *remoteStore, env map[string]string) {
	t.Helper()

	rig := startRelay(t, &rigOptions{
		remote: remote, extra: "evaluation:\n  environment: test\n",
		lookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	observer := dialResume(t, testclient.New(t), rig.url, tenantKey, "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, tenantKey)
	polled := false

	change := func() {
		t.Helper()

		rig.store.gen++

		if polled {
			rig.pollNext(rig.store.gen)

			return
		}

		polled = true

		rig.poll()
	}

	// a new flag set file with a flag file of its own appears after the next poll
	rig.store.put("flags/second.yaml", []byte(flagYAML(7)))
	rig.store.put(
		"flagsets/second.yaml",
		[]byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"),
	)
	change()

	status, value = rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 7, value, 0)

	// a changed flag file changes the answer, and the open stream is told with the id of the new state
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(2)))
	change()

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, tenantKey), told.id, "the stream tells the id of the new state")

	// once: the next event is the next change, not a second telling of this one
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(3)))
	change()

	again := observer.next(t)
	assert.NotEqual(t, told.id, again.id)
	assert.Equal(t, stateID(t, rig.url, tenantKey), again.id, "the stream tells the id of the new state")

	// a removed flag set file removes its key, unless its source names it by key: then the flags stay, and the round
	// makes no generation
	rig.store.remove("flagsets/second.yaml")

	if remote.keepsMissing {
		// the consumer reads the events after the round: tick until the status has the problem
		file := connName + "/flagsets/second.yaml"
		problem := rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
			_, found := invalid[file]

			return found
		})[file]
		assert.True(t, problem.KeptPrevious)

		status, value = rig.evaluate(cloudSecondKey)
		assert.Equal(t, http.StatusOK, status)
		assert.InDelta(t, 7, value, 0)

		return
	}

	change()

	status, _ = rig.evaluate(cloudSecondKey)
	assert.Equal(t, http.StatusUnauthorized, status)
}

// The relay on Google Cloud Storage (fake-gcs-server, in process).
func TestE2E_RelayGCSSource(t *testing.T) {
	t.Parallel()

	server, err := fakestorage.NewServerWithOptions(
		fakestorage.Options{Scheme: "http", Host: "127.0.0.1", NoListener: false},
	)
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsBucketName})

	runCloudRelay(t, &remoteStore{
		connection: "    type: googleStorage\n    bucket: " + gcsBucketName + "\n    endpoint: " + server.URL() +
			"/storage/v1/\n",
		put: func(key string, data []byte) {
			server.CreateObject(fakestorage.Object{BucketName: gcsBucketName, Name: key, Content: data})
		},
		remove: func(key string) {
			require.NoError(t, server.Client().Bucket(gcsBucketName).Object(key).Delete(context.Background()))
		},
	}, nil)
}

// plantedServiceAccount is a service account key file whose private key is generated for the test, with the token
// endpoint at tokenURL.
func plantedServiceAccount(t *testing.T, tokenURL string) (string, string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	doc, err := jsonv2.Marshal(map[string]string{
		"type": "service_account", "project_id": "p", "private_key_id": "k", "client_email": "sa@p.example",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "token_uri": tokenURL,
	}, jsonkit.Wire())
	require.NoError(t, err)

	return string(doc), base64.StdEncoding.EncodeToString(der)[:40]
}

// runCredentialScan runs the relay on a cloud source whose credentials hold the planted secrets, breaks the store, lets
// one poll fail, and looks at everything the relay prints or serves for a secret: logs, standard output, the info and
// the metrics, the readiness answer.
func runCredentialScan(t *testing.T, remote *remoteStore, env map[string]string, breakStore func(), secrets []string) {
	t.Helper()

	rig := startRelay(t, &rigOptions{
		remote: remote, extra: "evaluation:\n  environment: test\nauth:\n  adminKeys: [" + adminKey + "]\n",
		lookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
	})
	rig.awaitGeneration(1)

	// the signal of the first round is taken, the store breaks, and the next poll fails
	select {
	case <-rig.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the reader did not end its first round")
	}

	breakStore()

	select {
	case rig.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(t, "the reader is not waiting for a tick")
	}

	select {
	case <-rig.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the reader did not end its round")
	}

	outputs := make([]string, 0, 5)
	outputs = append(outputs, rig.stderr.String(), rig.stdout.String())

	for _, path := range []string{infoPath, readyPath, "/metrics"} {
		_, body := get(t, rig.opsURL+path, http.Header{"X-Api-Key": {adminKey}})
		outputs = append(outputs, body)
	}

	assert.Contains(t, rig.stderr.String(), "the pass failed", "the failure is in the log that is scanned")

	for _, out := range outputs {
		for _, secret := range secrets {
			assert.NotContains(t, out, secret)
		}
	}
}

// The key file of a Google connection never shows in what the relay prints or serves, also while its store fails.
func TestE2E_RelayCloudSourceNeverShowsACredential(t *testing.T) {
	t.Parallel()

	server, err := fakestorage.NewServerWithOptions(
		fakestorage.Options{Scheme: "http", Host: "127.0.0.1", NoListener: false},
	)
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsBucketName})

	token := testsecret.Decode("UExBTlRFRC1BQ0NFU1MtVE9LRU4tOTg3NjU0MzIxMA==")

	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(
			[]byte(
				`{"access_token":"` + token + `","token_type":"` + testsecret.Decode(
					"QmVhcmVy",
				) + `","expires_in":3600}`,
			),
		)
	}))
	t.Cleanup(tokens.Close)

	file, privatePart := plantedServiceAccount(t, tokens.URL+"/token")

	runCredentialScan(t, &remoteStore{
		connection: "    type: googleStorage\n    bucket: " + gcsBucketName + "\n    endpoint: " + server.URL() +
			"/storage/v1/\n    credentialsJson: {fromEnv: GCSKEY}\n",
		put: func(k string, data []byte) {
			server.CreateObject(fakestorage.Object{BucketName: gcsBucketName, Name: k, Content: data})
		},
		remove: func(k string) {
			require.NoError(t, server.Client().Bucket(gcsBucketName).Object(k).Delete(context.Background()))
		},
	}, map[string]string{"GCSKEY": file}, server.Stop, []string{token, privatePart, "PRIVATE KEY"})
}

// azureRemote is the flag store of a relay on the fake of the Blob service, with the account key the environment holds.
func azureRemote(t *testing.T, backend *cloudfake.Azure) *remoteStore {
	t.Helper()

	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	return &remoteStore{
		connection: "    type: azureBlobStorage\n    accountName: " + cloudfake.AzureAccount + "\n    container: " +
			cloudfake.AzureContainer + "\n    endpoint: " + backend.Endpoint(srv.URL) +
			"\n    accountKey: {fromEnv: " + azureKeyEnv + "}\n",
		put:    func(k string, data []byte) { require.NoError(t, backend.Put(k, data)) },
		remove: func(k string) { require.NoError(t, backend.Delete(k)) },
	}
}

// The relay on Azure Blob Storage (the fake of the Blob service, in process).
func TestE2E_RelayAzureFakeSource(t *testing.T) {
	t.Parallel()

	runCloudRelay(t, azureRemote(t, cloudfake.NewAzure("")), map[string]string{azureKeyEnv: cloudfake.AzureKey()})
}

// The account key of an Azure connection never shows in what the relay prints or serves, also while its store fails.
func TestE2E_RelayAzureSourceNeverShowsACredential(t *testing.T) {
	t.Parallel()

	const key = "PLANTED-ACCOUNT-KEY-0123456789"

	encoded := base64.StdEncoding.EncodeToString([]byte(key))
	backend := cloudfake.NewAzure("")

	runCredentialScan(t, azureRemote(t, backend), map[string]string{azureKeyEnv: encoded}, backend.GoDown,
		[]string{key, encoded})
}
