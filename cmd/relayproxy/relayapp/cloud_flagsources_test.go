package relayapp_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	cloudSecondKey = "22222222-2222-4222-8222-222222222222"
	gcsBucketName  = "flags"
)

// runCloudRelay starts the relay from a bootstrap file whose flag set files are in a bucket or a container, and walks
// the way of a user: flags served through OFREP, a changed flag file, a new flag set file with a flag file of its own,
// a removed flag set file. A change stream that was open before a change is told once, with the id of the new state.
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
	rig.store.put("flagsets/second.yaml", []byte("apiKeys: ["+cloudSecondKey+"]\nflags:\n  - {key: flags/second.yaml}\n"))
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
	assert.NotEmpty(t, told.id)

	// once: the next event is the next change, not a second telling of this one
	rig.store.put("flags/"+flagsObject+".yaml", []byte(flagYAML(3)))
	change()

	assert.NotEqual(t, told.id, observer.next(t).id)

	// a removed flag set file removes its key
	rig.store.remove("flagsets/second.yaml")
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
		connection: "    type: googleStorage\n    bucket: " + gcsBucketName + "\n    endpoint: " + server.URL() + "/storage/v1/\n",
		put: func(key string, data []byte) {
			server.CreateObject(fakestorage.Object{BucketName: gcsBucketName, Name: key, Content: data})
		},
		remove: func(key string) {
			require.NoError(t, server.Client().Bucket(gcsBucketName).Object(key).Delete(context.Background()))
		},
	}, nil)
}
