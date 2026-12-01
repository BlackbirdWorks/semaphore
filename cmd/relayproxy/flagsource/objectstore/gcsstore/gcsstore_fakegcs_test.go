package gcsstore_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

// fakeGCSBackend arranges objects on fake-gcs-server, an implementation of the API that does not come from this
// repository: it checks that the hand-written fake of the JSON API does not agree with a mistake of the store.
type fakeGCSBackend struct {
	server *fakestorage.Server
}

func (b *fakeGCSBackend) Put(key string, content []byte) error {
	_, err := b.write(key, content)

	return err
}

func (b *fakeGCSBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *fakeGCSBackend) PutVersion(key string, content []byte) (string, error) {
	return b.write(key, content)
}

func (b *fakeGCSBackend) Delete(key string) error {
	err := b.server.Client().Bucket(gcsBucket).Object(key).Delete(context.Background())
	if err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}

	return nil
}

func (*fakeGCSBackend) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*fakeGCSBackend) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*fakeGCSBackend) HangBody(string) (*storetest.Hang, error) {
	return nil, storetest.ErrUnsupported
}

func (b *fakeGCSBackend) write(key string, content []byte) (string, error) {
	b.server.CreateObject(fakestorage.Object{
		BucketName: gcsBucket, Name: key, Content: content,
	})

	obj, err := b.server.GetObject(gcsBucket, key)
	if err != nil {
		return "", fmt.Errorf("get %s: %w", key, err)
	}

	return strconv.FormatInt(obj.Generation, 10), nil
}

func fakeGCSFixture(t *testing.T) storetest.Fixture {
	t.Helper()

	server, err := fakestorage.NewServerWithOptions(
		fakestorage.Options{Scheme: "http", Host: "127.0.0.1", NoListener: false},
	)
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsBucket, VersioningEnabled: true})

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: server.URL() + "/storage/v1/",
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	const noArrange = "fake-gcs-server cannot be told to fail, throttle or stall: the hand-written fake covers it"

	return storetest.Fixture{
		Store:   store,
		Backend: &fakeGCSBackend{server: server},
		Unsupported: storetest.CloudWaivers().
			With(storetest.CapDeny, noArrange).
			With(storetest.CapTransient, noArrange).
			With(storetest.CapThrottle, noArrange).
			With(storetest.CapHang, noArrange).
			With(storetest.CapHangBody, noArrange),
	}
}

// TestConformance_FakeGCSServer runs the conformance suites of the store against fake-gcs-server.
func TestConformance_FakeGCSServer(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "fake-gcs-server", fakeGCSFixture(t).Unsupported, fakeGCSFixture)

	t.Logf("unsupported: %v", report.Unsupported)
	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
}
