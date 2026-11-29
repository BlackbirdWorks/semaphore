package corehttp_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	changeOpenObject = "flags-open"
	changeOpenSet    = "public-set"
	changeTenantFlag = "string-flag"
	changeOpenYAML   = `
open-a:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
open-b:
  variations: {x: 1, y: 2}
  defaultRule: {name: default, variation: x}
`
)

type changeAnswer struct {
	Flags map[string]uint32 `json:"flags"`
	Hash  uint32            `json:"hash"`
}

func getChange(t *testing.T, url string, headers http.Header) changeAnswer {
	t.Helper()

	status, _, body := do(t, http.MethodGet, url+pathChange, "", headers)
	require.Equal(t, http.StatusOK, status, string(body))

	var got changeAnswer
	require.NoError(t, json.Unmarshal(body, &got))

	return got
}

// The flag change endpoint of the real relay wiring answers for a flag set with a key and for the public flag set
// (never the 500 of a flag set without hashes), and after a reload only the hash of the flag that changed moves.
func TestE2E_FlagChangeAnswersAfterAReload(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{})
	rig.flags[changeOpenObject] = []byte(changeOpenYAML)
	rig.sets = append(rig.sets, controlplane.FlagSet{Name: changeOpenSet, Sources: []string{changeOpenObject}})
	rig.publish(t)
	rig.poll(t)

	tests := []struct {
		name    string
		headers http.Header
		object  string
		yaml    string
		changed string
		after   string
	}{
		{
			name: "a flag set with a key", headers: keyHeader(tenantKey), object: flagsObject, yaml: flagsYAML,
			changed: changeTenantFlag, after: strings.Replace(flagsYAML, "a: alpha", "a: gamma", 1),
		},
		{
			name: "the public flag set", headers: http.Header{}, object: changeOpenObject, yaml: changeOpenYAML,
			changed: "open-b", after: strings.Replace(changeOpenYAML, "x: 1", "x: 3", 1),
		},
	}

	before := make([]changeAnswer, len(tests))

	for i, tt := range tests {
		before[i] = getChange(t, rig.url, tt.headers)
		require.NotEmpty(t, before[i].Flags, tt.name)
		require.Contains(t, before[i].Flags, tt.changed, tt.name)
	}

	for _, tt := range tests {
		rig.flags[tt.object] = []byte(tt.after)
	}

	rig.publish(t)
	rig.poll(t)

	for i, tt := range tests {
		after := getChange(t, rig.url, tt.headers)

		assert.NotEqual(t, before[i].Hash, after.Hash, tt.name)
		require.Len(t, after.Flags, len(before[i].Flags), tt.name)

		for key, hash := range before[i].Flags {
			if key == tt.changed {
				assert.NotEqual(t, hash, after.Flags[key], "%s: %s changed", tt.name, key)

				continue
			}

			assert.Equal(t, hash, after.Flags[key], "%s: %s did not change", tt.name, key)
		}
	}
}
