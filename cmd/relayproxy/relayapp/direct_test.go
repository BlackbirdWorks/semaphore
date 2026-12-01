package relayapp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	ofrepBody     = `{"context":{"targetingKey":"u"}}`
	directSetFile = "apiKeys: [" + tenantKey + "]\nflags:\n  - {key: flags/a.yaml}\n"
)

// The plain form of the bootstrap file: the `flags` section names the flag files, and there is no flag set file
// anywhere. With no API key the flag set is public; a changed flag file and a new one below the prefix are served
// after one pass.
func TestRunServesTheFlagsSectionWithNoFlagSetFile(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{
		plain:  "flags:\n  sources:\n    - {connection: " + connName + ", prefix: flags/}\n",
		direct: func(s *store) { s.put("flags/a.yaml", []byte(flagYAML(1))) },
	})
	rig.awaitGeneration(1)

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status, "a request with no key is served by the public flag set")
	assert.InDelta(t, 1, value, 0)

	// a changed flag file and a new one below the prefix: both are served after one pass
	rig.store.put("flags/a.yaml", []byte(flagYAML(2)))
	rig.store.put("flags/b.yaml", []byte(flagYAMLOf("g", 7)))
	rig.store.gen++
	rig.poll()

	_, value = rig.evaluate("")
	assert.InDelta(t, 2, value, 0)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, http.Header{
		headerContentType: {mimeJSON},
	})
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`)
}

// With apiKeys in the section the flag set is private: a request with no key is refused, the key is served.
func TestRunServesTheFlagsSectionWithKeys(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{
		plain: "flags:\n  sources:\n    - {connection: " + connName + ", key: flags/a.yaml}\n" +
			"  apiKeys: [" + tenantKey + "]\n",
		direct: func(s *store) { s.put("flags/a.yaml", []byte(flagYAML(1))) },
	})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate("")
	assert.Equal(t, http.StatusUnauthorized, status)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)
}
