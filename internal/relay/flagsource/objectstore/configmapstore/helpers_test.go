package configmapstore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
)

// The namespace, the ConfigMap and the keys of the tests.
const (
	nsName    = "flags-ns"
	cmName    = "flag-sets"
	keyFlags  = "flags.yaml"
	bodyFlags = "flags: []\n"
	limit     = 1 << 20
)

// startAPI serves a fake of the API server on a loopback port.
func startAPI(t *testing.T) (*kubefake.Server, *httptest.Server) {
	t.Helper()

	api := kubefake.New()
	srv := httptest.NewServer(api)

	t.Cleanup(srv.Close)

	return api, srv
}

// storeOn builds a store of the ConfigMap on the server; mod adjusts the setting.
func storeOn(t *testing.T, address string, mod func(*configmapstore.Config)) *configmapstore.Store {
	t.Helper()

	cfg := &configmapstore.Config{Namespace: nsName, ConfigMap: cmName, Endpoint: address}
	if mod != nil {
		mod(cfg)
	}

	store, err := configmapstore.New(cfg)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	return store
}

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store *configmapstore.Store, key, etag string) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// backend arranges the ConfigMap of the fake for the conformance suites.
type backend struct{ api *kubefake.Server }

func (b backend) Put(key string, content []byte) error {
	b.api.SetKey(nsName, cmName, key, content)

	return nil
}

func (b backend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b backend) Delete(key string) error {
	b.api.RemoveKey(nsName, cmName, key)

	return nil
}

// Fail arranges a fault for every read: a ConfigMap is read whole, so no key can fail alone.
func (b backend) Fail(_ string, fault storetest.Fault) error {
	b.api.Fail(0)
	b.api.Throttle(0)

	switch fault {
	case storetest.FaultDenied:
		b.api.Fail(403)
	case storetest.FaultTransient:
		b.api.Fail(503)
	case storetest.FaultThrottled:
		b.api.Throttle(1)
	case storetest.FaultNone:
	}

	return nil
}

func (b backend) Hang(string) (*storetest.Hang, error) {
	hang := storetest.NewHang()
	b.api.Hold(hang.Block)

	return hang, nil
}

func (b backend) HangBody(string) (*storetest.Hang, error) {
	hang := storetest.NewHang()
	b.api.Stall(hang.Block)

	return hang, nil
}

func (backend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

// kubefakeRequest is a request that the fake saw.
type kubefakeRequest = kubefake.Request

// errorAs returns the FetchError of an error.
func errorAs(err error) (*objectstore.FetchError, bool) {
	return errors.AsType[*objectstore.FetchError](err)
}

// formatted is the store printed with the verbs that show the most.
func formatted(value any) string {
	return fmt.Sprintf("%v", value)
}
