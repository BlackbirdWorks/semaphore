package controlplane_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

func TestValidateObject(t *testing.T) {
	t.Parallel()

	const (
		goodFlags    = "f:\n  variations:\n    a: 1\n    b: 2\n  defaultRule:\n    variation: a\n"
		goodSet      = "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: one\n    sources: [flags]\n"
		goodSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [a]\n"
	)

	tests := []struct {
		name    string
		kind    string
		format  string
		body    string
		wantErr error
		wantMsg string
		wantSet bool
	}{
		{name: "flags", kind: controlplane.KindFlags, format: controlplane.FormatYAML, body: goodFlags},
		{
			name: "flags in toml are read by the relay, not here", kind: controlplane.KindFlags,
			format: controlplane.FormatTOML, body: "[f]\n",
		},
		{
			name: "flags that do not decode", kind: controlplane.KindFlags, format: controlplane.FormatYAML,
			body: "f: [", wantErr: controlplane.ErrDecode, wantMsg: "decode flags",
		},
		{
			name: "flags that are not valid", kind: controlplane.KindFlags, format: controlplane.FormatYAML,
			body: "f:\n  variations: {}\n", wantErr: controlplane.ErrInvalid, wantMsg: "validate flags",
		},
		{
			name: "flag sets", kind: controlplane.KindFlagSets, format: controlplane.FormatYAML, body: goodSet,
			wantSet: true,
		},
		{
			name:    "flag sets that do not decode",
			kind:    controlplane.KindFlagSets,
			format:  controlplane.FormatYAML,
			body:    "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets: [",
			wantErr: controlplane.ErrDecode,
			wantMsg: "decode flag sets",
		},
		{name: "segments", kind: controlplane.KindSegments, format: controlplane.FormatYAML, body: goodSegments},
		{
			name: "segments that do not decode", kind: controlplane.KindSegments, format: controlplane.FormatYAML,
			body: "segments: [", wantErr: controlplane.ErrDecode, wantMsg: "decode segments",
		},
		{
			name: "segments that are not valid", kind: controlplane.KindSegments, format: controlplane.FormatYAML,
			body:    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: Beta\n    members: [a]\n",
			wantErr: controlplane.ErrInvalid, wantMsg: "validate segments",
		},
		{
			name: "an unknown kind", kind: "other", format: controlplane.FormatYAML, body: "x: 1\n",
			wantErr: controlplane.ErrInvalid, wantMsg: `kind "other"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entry := &controlplane.ManifestObject{Kind: tt.kind, Format: tt.format}

			_, doc, err := controlplane.ValidateObject(entry, []byte(tt.body))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Contains(t, err.Error(), tt.wantMsg)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantSet, doc != nil)
		})
	}
}
