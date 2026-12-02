package redisstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/dialtest"
)

const (
	reasonNoVersions = "Redis keeps no older version of a key"
	reasonNoThrottle = "Redis has no throttling answer"
)

func waivers() storetest.Waivers {
	return storetest.NewWaivers().With(storetest.CapVersions, reasonNoVersions).
		With(storetest.CapThrottle, reasonNoThrottle)
}

func fixture(t *testing.T) storetest.Fixture {
	t.Helper()

	stub := dialtest.StartStub(t, nil, nil)

	return storetest.Fixture{
		Store: storeOn(t, stub.Address(), nil, nil), Backend: backend{stub: stub}, Unsupported: waivers(),
	}
}

func TestConformance_RedisStore(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "stub", waivers(), fixture)

	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
}

func TestConformance_RedisStoreLister(t *testing.T) {
	t.Parallel()

	storetest.RunLister(t, "stub", func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		stub := dialtest.StartStub(t, nil, nil)
		store := storeOn(t, stub.Address(), nil, nil)

		return storetest.ListerFixture{
			Store:      store,
			Lister:     store,
			Backend:    backend{stub: stub},
			NoModified: reasonNoTime,
		}
	})
}

// reasonNoTime is why the listing reports no modification time.
const reasonNoTime = "Redis keeps no time for a key"

var _ = redisstore.ErrAuth
