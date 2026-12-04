package model_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest/model"
	helpermodel "github.com/blackbirdworks/semaphore/internal/flagmanifest/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func TestFlagManifest_MarshalJSON_includesSchema(t *testing.T) {
	t.Parallel()

	m := model.FlagManifest{Flags: map[string]helpermodel.FlagDefinition{}}
	raw, err := jsonv2.Marshal(m, jsonkit.Indented("  "))
	require.NoError(t, err)
	require.Contains(t, string(raw), `"$schema": "`+model.DefaultFlagManifestSchemaURL+`"`)
}
