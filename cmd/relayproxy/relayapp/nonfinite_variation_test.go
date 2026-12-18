package relayapp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A TOML flag file spells NaN and infinity natively. A flag with one in a variation is refused at load, by its key, and
// the other flags of the file are served: before, the one flag made the bulk evaluation, all flags and the
// configuration answers 500 for every flag of the set.
const nonFiniteTOML = `
[good-flag.variations]
"on" = true
"off" = false
[good-flag.defaultRule]
variation = "on"
[nan-flag.variations]
a = nan
b = 1.5
[nan-flag.defaultRule]
variation = "a"
[inf-flag.variations]
a = 1.5
b = -inf
[inf-flag.defaultRule]
variation = "b"
[step-flag.variations]
a = 1.5
[step-flag.defaultRule]
variation = "a"
[[step-flag.scheduledRollout]]
date = 2031-01-01T00:00:00Z
[step-flag.scheduledRollout.variations]
a = nan
`

func TestNonFiniteVariationIsRefusedPerFlag(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.gen++
	rig.store.put("flags/"+flagsObject+".toml", []byte(nonFiniteTOML))
	rig.store.put("flagsets/"+tenantSet+".yaml",
		[]byte("name: "+tenantSet+"\napiKeys: ["+tenantKey+"]\nflags:\n  - {key: flags/"+flagsObject+".toml}\n"))
	rig.poll()

	headers := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}
	ctx := `{"context":{"targetingKey":"u1"}}`

	status, body := doRequest(t, http.MethodPost, rig.url+pathBulk, ctx, headers)
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, `"key":"good-flag"`)
	assert.NotContains(t, body, "nan-flag")
	assert.NotContains(t, body, "inf-flag")
	assert.NotContains(t, body, "step-flag")

	status, body = doRequest(t, http.MethodPost, rig.url+pathAllFlags, `{"evaluationContext":{"key":"u1"}}`, headers)
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "good-flag")

	status, body = doRequest(t, http.MethodPost, rig.url+pathConfig, `{}`, headers)
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "good-flag")
	assert.NotContains(t, body, "nan-flag")
	assert.NotContains(t, body, "step-flag")

	status, _ = doRequest(t, http.MethodPost, rig.url+pathBulk+"/nan-flag", ctx, headers)
	assert.Equal(t, http.StatusNotFound, status)

	assert.Contains(t, rig.stderr.String(), "nan-flag")
}
