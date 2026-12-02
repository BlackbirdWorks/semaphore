package configmapstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

// reasonNoVersions is why the store waives the version cases: a ConfigMap keeps no old versions of its keys.
const reasonNoVersions = "a ConfigMap keeps no older version of a key"

// reasonWhole is why the store waives the fault cases: the cases fail one key and read another, and a ConfigMap is
// read whole, so a refused or failed read of it hits every key. The classification of each answer has its own
// rows (TestStore_Get_Answers).
const reasonWhole = "a ConfigMap is read whole: a failed answer of the API server hits every key"

func waivers() storetest.Waivers {
	return storetest.NewWaivers().With(storetest.CapVersions, reasonNoVersions).
		With(storetest.CapDeny, reasonWhole).With(storetest.CapTransient, reasonWhole).
		With(storetest.CapThrottle, reasonWhole)
}

func fixture(t *testing.T) (storetest.Fixture, *configmapstore.Store) {
	t.Helper()

	api, srv := startAPI(t)
	store := storeOn(t, srv.URL, nil)

	return storetest.Fixture{Store: store, Backend: backend{api: api}, Unsupported: waivers()}, store
}

func TestConformance_Store(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "kubefake", waivers(), func(t *testing.T) storetest.Fixture {
		t.Helper()

		got, _ := fixture(t)

		return got
	})

	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
}

func TestConformance_Lister(t *testing.T) {
	t.Parallel()

	storetest.RunLister(t, "kubefake", func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		got, store := fixture(t)

		return storetest.ListerFixture{Store: got.Store, Lister: store, Backend: got.Backend}
	})
}
