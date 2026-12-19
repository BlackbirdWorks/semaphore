package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// An admin key is no key of a client route: with the real key resolver, the flag change, flag configuration and
// manifest routes refuse it with the answer of an unknown key, in the X-API-Key header and as a bearer token. The
// flag set of a key is looked up from the key, so no route serves a flag set to an admin key.
func TestE2E_AdminKeyIsRefusedOnTheClientRoutes(t *testing.T) {
	t.Parallel()

	plainAdmin := testsecret.Decode("cGxhaW4tYWRtaW4ta2V5")

	routes := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "the flag change", method: http.MethodGet, path: pathChange},
		{name: "the flag configuration", method: http.MethodPost, path: pathConfig, body: configAll},
		{name: "the manifest", method: http.MethodGet, path: pathManifest},
	}

	credentials := []struct {
		headers func(key string) http.Header
		name    string
		key     string
	}{
		{name: "x-api-key", key: adminKey, headers: keyHeader},
		{name: "bearer", key: adminKey, headers: bearer},
		{name: "plain string key x-api-key", key: plainAdmin, headers: keyHeader},
		{name: "plain string key bearer", key: plainAdmin, headers: bearer},
	}

	for _, route := range routes {
		for _, cred := range credentials {
			t.Run(route.name+"/"+cred.name, func(t *testing.T) {
				t.Parallel()

				rig := newV2(t)
				rig.setAdmin(t, adminKey+", "+plainAdmin)

				status, header, body := do(t, route.method, rig.serverFor(route.path)+route.path, route.body,
					cred.headers(cred.key))

				require.Equal(t, http.StatusUnauthorized, status)
				assert.NotContains(t, string(body), cred.key)
				assert.Contains(t, header.Get("Content-Type"), "application/json")
			})
		}
	}
}
