package valkeystore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const (
	reasonNoVersions = "Redis keeps no older version of a key"
	reasonNoThrottle = "Redis has no throttling answer"
)

func waivers() storetest.Waivers {
	return storetest.NewWaivers().With(storetest.CapVersions, reasonNoVersions).
		With(storetest.CapThrottle, reasonNoThrottle)
}

// withRetry lets valkey-go send a command again when its connection was cut: a read that was cancelled while it waited
// leaves a connection that the next read cannot use, and with the retry of the connection off (the default) that read
// fails once and the next poll reads again.
//
// The write bound is short here: the cases that cancel a read end the held connection with it.
func withRetry(o *valkey.ClientOption) {
	o.DisableRetry = false
	o.ConnWriteTimeout = time.Second
}

// boundedReads ends the retries of valkey-go at a deadline of the store: it retries a server that is loading until the
// deadline.
func boundedReads(cfg *valkeystore.Config) { cfg.RequestTimeout = 2 * time.Second }

func fixture(t *testing.T) storetest.Fixture {
	t.Helper()

	stub := dialtest.StartStub(t, nil, nil)

	return storetest.Fixture{
		Store: storeOn(
			t,
			stub.Address(),
			withRetry,
			boundedReads,
		),
		Backend:     backend{stub: stub},
		Unsupported: waivers(),
	}
}

func TestConformance_ValkeyStore(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "stub", waivers(), fixture)

	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	assert.Contains(t, report.Ran, storetest.CaseKeyRefusal)
}

func TestConformance_ValkeyStoreLister(t *testing.T) {
	t.Parallel()

	storetest.RunLister(t, "stub", func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		stub := dialtest.StartStub(t, nil, nil)
		store := storeOn(t, stub.Address(), withRetry, nil)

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

var _ = valkeystore.ErrAuth
