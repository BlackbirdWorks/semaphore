package corehttp_test

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noPanicValue checks every answer that says anything about the source: the probes, /info and the status of the core.
func noPanicValue(t *testing.T, rig *v2, msg string) {
	t.Helper()

	for _, path := range []string{"/readyz", "/startupz", "/livez", "/info"} {
		code, body := rig.probe(t, path)
		assert.NotEqual(t, http.StatusNotFound, code, msg+" "+path+" is a route of the server")
		assert.NotContains(t, body, panicMarker, msg+" "+path)
	}

	assert.NotContains(t, fmt.Sprintf("%+v", rig.core.Status()), panicMarker, msg+" status of the core")
}

// A flag source that panics at every read, before a first good read: the relay is not ready, and says why.
func TestProbes_SourcePanicsBeforeAGoodRead(t *testing.T) {
	t.Parallel()

	panics := &atomic.Bool{}
	panics.Store(true)

	rig := newV2With(t, &v2Options{cold: true, listPanics: panics})

	for range 3 {
		rig.tick(t)
	}

	// the pass of the reader ends before the flag data handles the failed read: wait until it is in the status
	require.Eventually(t, func() bool {
		return len(rig.core.Status().FlagSources.Data.Unread) > 0
	}, waitBound, time.Millisecond, "the failed read of the source is not in the status")

	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"flag-source-unread"}`)
	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	noPanicValue(t, rig, "before the first good read")
}

// A flag source that panics at every read, after a good read: the relay stays ready, says degraded, serves the last
// good flags and shows the source failing, with no panic value in any answer; good passes make it serving again.
func TestProbes_SourcePanicsAfterAGoodRead(t *testing.T) {
	t.Parallel()

	panics := &atomic.Bool{}
	rig := newV2With(t, &v2Options{listPanics: panics})

	evaluate := func() int {
		code, _, _ := do(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/bool-flag",
			`{"context":{"targetingKey":"u"}}`, http.Header{xAPIKey: {tenantKey}, "Content-Type": {"application/json"}})

		return code
	}

	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
	require.Equal(t, http.StatusOK, evaluate())

	panics.Store(true)

	for range 5 {
		rig.tick(t)
	}

	rig.awaitIncomplete(t)
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyDegraded)
	assert.Equal(t, http.StatusOK, evaluate(), "the last good flags are served")
	assert.Equal(t, uint64(1), configInfoOf(t, rig.opsURL).Config.Generation)
	assert.NotEmpty(t, rig.core.Status().FlagSources.Data.Incomplete, "the status shows the source failing")
	noPanicValue(t, rig, "while the source panics")

	// good passes after the failures: the status is clean again within a few of them
	panics.Store(false)

	serving := false

	for range 10 {
		rig.tick(t)
		rig.awaitPassesHandled(t)

		if _, body := rig.probe(t, "/readyz"); strings.Contains(body, `"serving"`) {
			serving = true

			break
		}
	}

	assert.True(t, serving, "good passes make the relay serving again")
	assert.Empty(t, rig.core.Status().FlagSources.Data.Incomplete)
	assert.Equal(t, http.StatusOK, evaluate())
}
