package configmapstore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

// reasonNoVersions is why the store waives the version cases: a ConfigMap keeps no old versions of its keys.
const reasonNoVersions = "a ConfigMap keeps no older version of a key"

// reasonWhole is why the store waives the fault cases: the suite fails one key and then reads another, expecting the
// other to answer ("another key is not affected"). A ConfigMap is read whole, so an answer of the API server that
// fails hits every key and that step cannot hold. Every other step of those cases (the class of the failure for an
// unconditional and a conditional read, the recovery with the ETag held) has its own rows in
// TestConfigMapStore_Get_FaultsAndRecovery.
const reasonWhole = "the API server answers for the whole ConfigMap: a failed answer hits every key"

func waivers() storetest.Waivers {
	return storetest.NewWaivers().With(storetest.CapVersions, reasonNoVersions).
		With(storetest.CapDeny, reasonWhole).With(storetest.CapTransient, reasonWhole).
		With(storetest.CapThrottle, reasonWhole)
}

func fixture(t *testing.T) storetest.Fixture {
	t.Helper()

	api, srv := startAPI(t)
	store := storeOn(t, srv.URL, nil)

	return storetest.Fixture{
		Store: store, Backend: backend{api: api}, Unsupported: waivers(),
		// a read that overlaps another and is older than it is refused, as a retryable answer
		InFlightError: func(err error) bool { return errors.Is(err, configmapstore.ErrStaleRead) },
	}
}

func TestConformance_ConfigMapStore(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "kubefake", waivers(), fixture)

	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
}
