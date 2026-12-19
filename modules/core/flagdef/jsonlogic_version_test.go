package flagdef_test

import (
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	jsonLogicModule = "github.com/diegoholiveira/jsonlogic/v3"
	// jsonLogicGOFFVersion is the version GO Feature Flag pins. Newer versions answer arithmetic on a missing,
	// boolean or non-numeric operand differently (issue #760). Change it only when GO Feature Flag changes its pin;
	// see the JsonLogic entry in UPSTREAM.md.
	jsonLogicGOFFVersion = "v3.10.2"
)

// TestJSONLogicLibraryVersionMatchesGOFF fails when go.mod holds another version of the JsonLogic library than the
// one GO Feature Flag pins, for example after a dependency update bot raised it.
func TestJSONLogicLibraryVersionMatchesGOFF(t *testing.T) {
	t.Parallel()

	info, ok := debug.ReadBuildInfo()
	require.True(t, ok, "build information is not available")

	for _, dep := range info.Deps {
		if dep.Path != jsonLogicModule {
			continue
		}

		assert.Equal(t, jsonLogicGOFFVersion, dep.Version,
			"go.mod holds %s %s, but GO Feature Flag pins %s: answers of JsonLogic rules would differ from GO Feature Flag (see UPSTREAM.md, issue #760); do not raise the version unless GO Feature Flag does",
			jsonLogicModule, dep.Version, jsonLogicGOFFVersion)

		return
	}

	t.Fatalf("%s is not a dependency of this test binary", jsonLogicModule)
}
