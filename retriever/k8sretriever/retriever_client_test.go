package k8sretriever_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/blackbirdworks/semaphore/retriever/k8sretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

// Calls that start together build the client once: under -race the first calls read and write the client of the
// retriever, which fails without a lock.
func TestRetriever_ConcurrentFirstRetrieve(t *testing.T) {
	t.Parallel()

	network := newNetwork()

	r := &k8sretriever.Retriever{
		ClientConfig: rest.Config{
			Host:      "http://kube.test",
			Transport: network,
		},
		Namespace:     namespace,
		ConfigMapName: configMapOne,
		Key:           valid,
	}

	var wg sync.WaitGroup

	errs := make(chan error, 8)

	for range 8 {
		wg.Go(func() {
			_, err := r.Retrieve(t.Context())
			errs <- err
		})
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}

// A client set by the caller is used instead of the one built from the configuration, which here points nowhere.
func TestRetriever_SetClient(t *testing.T) {
	t.Parallel()

	network := newNetwork()

	client, err := kubernetes.NewForConfig(&rest.Config{Host: "http://kube.test", Transport: network})
	require.NoError(t, err)

	r := &k8sretriever.Retriever{
		ClientConfig: rest.Config{
			Host: "http://127.0.0.1:1",
		},
		Namespace:     namespace,
		ConfigMapName: configMapOne,
		Key:           valid,
	}
	r.SetClient(client)

	got, err := r.Retrieve(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "flag: {}", string(got))
}

// newNetwork serves a fake API server with the config map at kube.test.
func newNetwork() *memhttp.Net {
	api := kubefake.New()
	api.Create(namespace, configMapOne, map[string]string{valid: "flag: {}"})

	network := memhttp.New()
	network.Handle("kube.test", api)

	return network
}
