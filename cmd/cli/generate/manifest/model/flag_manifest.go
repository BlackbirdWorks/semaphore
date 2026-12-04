package model

import (
	jsonv2 "encoding/json/v2"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/flagmanifest/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// DefaultFlagManifestSchemaURL is the JSON Schema URL emitted for every serialized
// flag manifest ($schema), per Open Feature CLI tooling.
//
//nolint:lll // long literal that can not be wrapped
const DefaultFlagManifestSchemaURL = "https://raw.githubusercontent.com/open-feature/cli/refs/heads/main/schema/v0/flag-manifest.json"

// FlagManifest is the machine-readable manifest envelope for CLI and tooling.
type FlagManifest struct {
	Flags map[string]model.FlagDefinition `json:"flags"`
}

// MarshalJSON always includes "$schema" so manifest files validate against the
// published Open Feature CLI schema.
func (m FlagManifest) MarshalJSON() ([]byte, error) {
	data, err := jsonv2.Marshal(
		struct { //nolint:govet // fieldalignment: field order is the order of the keys of the generated manifest
			Schema string                          `json:"$schema"`
			Flags  map[string]model.FlagDefinition `json:"flags"`
		}{
			Schema: DefaultFlagManifestSchemaURL,
			Flags:  m.Flags,
		}, jsonkit.Wire(),
	)
	if err != nil {
		return nil, fmt.Errorf("encoding the flag manifest: %w", err)
	}

	return data, nil
}
