package corehttp_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A file in a source that is listed later claims the API key of a flag set of an earlier source: on the running relay and
// on one that starts with both files, the key answers the flag set of the earlier source, and /info lists the planted
// file as invalid with the reason.
func TestInfo_EarlierSourceWinsAClaim(t *testing.T) {
	t.Parallel()

	const planted = "team-b/planted.yaml"

	plant := func(rig *v2) {
		rig.put("team-b/flags.yaml", []byte(flagsYAML))
		rig.put(planted, []byte("apiKeys: ["+tenantKey+"]\nflags:\n  - {key: team-b/flags.yaml}\n"))
	}

	tests := []struct {
		name string
		// plantFirst writes the planted file before the relay starts: a start that finds both files
		plantFirst bool
	}{
		{name: "the file is planted while the relay runs"},
		{name: "the relay starts with both files", plantFirst: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir() + "/control"

			if tt.plantFirst {
				rig := newV2With(t, &v2Options{cold: true, dir: dir})
				plant(rig)
			}

			rig := newV2With(
				t,
				&v2Options{dir: dir, moreSources: "    - {connection: " + connName + ", prefix: team-b/}\n"},
			)

			if !tt.plantFirst {
				plant(rig)

				ctx, cancel := context.WithTimeout(t.Context(), waitBound)
				defer cancel()

				_, err := rig.core.Refresh(ctx)
				require.NoError(t, err)
			}

			status, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
			assert.Equal(t, http.StatusOK, status, "the key still answers the flag set of the earlier source")

			info := configInfoOf(t, rig.url).Config.FlagSources
			require.NotNil(t, info)
			assert.Empty(t, info.Contested, "a claim with a winner is no contest")

			var reason string

			for _, inv := range info.Invalid {
				if inv.File == connName+"/"+planted {
					reason = inv.Reason
				}
			}

			assert.Contains(t, reason, "in an earlier source")
			assert.NotContains(t, reason, tenantKey)
		})
	}
}
