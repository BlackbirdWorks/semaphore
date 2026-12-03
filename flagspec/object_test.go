package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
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
		{name: "flags", kind: flagspec.KindFlags, format: flagspec.FormatYAML, body: goodFlags},
		{
			name: "flags in toml are read by the relay, not here", kind: flagspec.KindFlags,
			format: flagspec.FormatTOML, body: "[f]\n",
		},
		{
			name: "flags that do not decode", kind: flagspec.KindFlags, format: flagspec.FormatYAML,
			body: "f: [", wantErr: flagspec.ErrDecode, wantMsg: "decode flags",
		},
		{
			name: "flags that are not valid", kind: flagspec.KindFlags, format: flagspec.FormatYAML,
			body: "f:\n  variations: {}\n", wantErr: flagspec.ErrInvalid, wantMsg: "validate flags",
		},
		{
			name: "flag sets", kind: flagspec.KindFlagSets, format: flagspec.FormatYAML, body: goodSet,
			wantSet: true,
		},
		{
			name:    "flag sets that do not decode",
			kind:    flagspec.KindFlagSets,
			format:  flagspec.FormatYAML,
			body:    "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets: [",
			wantErr: flagspec.ErrDecode,
			wantMsg: "decode flag sets",
		},
		{name: "segments", kind: flagspec.KindSegments, format: flagspec.FormatYAML, body: goodSegments},
		{
			name: "segments that do not decode", kind: flagspec.KindSegments, format: flagspec.FormatYAML,
			body: "segments: [", wantErr: flagspec.ErrDecode, wantMsg: "decode segments",
		},
		{
			name: "segments that are not valid", kind: flagspec.KindSegments, format: flagspec.FormatYAML,
			body:    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: Beta\n    members: [a]\n",
			wantErr: flagspec.ErrInvalid, wantMsg: "validate segments",
		},
		{
			name: "an unknown kind", kind: "other", format: flagspec.FormatYAML, body: "x: 1\n",
			wantErr: flagspec.ErrInvalid, wantMsg: `kind "other"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			entry := &flagspec.ManifestObject{Kind: tt.kind, Format: tt.format}

			_, doc, err := flagspec.ValidateObject(entry, []byte(tt.body))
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
