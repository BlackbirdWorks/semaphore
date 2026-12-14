package corehttp_test

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noPanicValue checks every answer that says anything about the source: the probes, /info and the status of the core.
func noPanicValue(t *testing.T, rig *v2, msg string) {
	t.Helper()

	for _, path := range []string{"/readyz", "/startz", "/livez", "/info"} {
		_, body := rig.probe(t, path)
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

	rig.wantProbe(t, "/readyz", http.StatusServiceUnavailable, `{"ready":false,"reason":"flag-source-unread"}`)
	rig.wantProbe(t, "/livez", http.StatusOK, `{"live":true}`)
	noPanicValue(t, rig, "before the first good read")
}

// A flag source that panics at every read, after a good read: the relay stays ready, says degraded, serves the last good
// flags and shows the source failing, with no panic value in any answer; a good pass makes it serving again.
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

	for range 5 {
		rig.tick(t)

		if assert.Eventually(t, func() bool { return len(rig.core.Status().FlagSources.Data.Objects) > 0 }, waitBound,
			time.Millisecond) && len(rig.core.Status().FlagSources.Data.Incomplete) == 0 {
			serving = true

			break
		}
	}

	assert.True(t, serving, "a good pass clears the failure of the source")
	rig.wantProbe(t, "/readyz", http.StatusOK, bodyServing)
	assert.Equal(t, http.StatusOK, evaluate())
}
