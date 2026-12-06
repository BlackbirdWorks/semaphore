package dto_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// The span attributes of a flag are read from the three formats of a flag file, and converted both ways.
func TestDTO_SpanAttributes(t *testing.T) {
	t.Parallel()

	want := &spanattr.AttributeLists{
		RequestHeaders: []string{"x-tenant-id", "X-Client"},
		FlagMetadata:   []string{"team"},
	}

	tests := []struct {
		decode func(t *testing.T, out *dto.DTO)
		name   string
	}{
		{name: "yaml", decode: func(t *testing.T, out *dto.DTO) {
			t.Helper()
			require.NoError(
				t,
				yaml.Unmarshal(
					[]byte("spanAttributes:\n  requestHeaders: [x-tenant-id, X-Client]\n  flagMetadata: [team]\n"),
					out,
				),
			)
		}},
		{name: "json", decode: func(t *testing.T, out *dto.DTO) {
			t.Helper()
			require.NoError(
				t,
				jsonv2.Unmarshal(
					[]byte(`{"spanAttributes":{"requestHeaders":["x-tenant-id","X-Client"],"flagMetadata":["team"]}}`),
					out,
					jsonkit.Lenient(),
				),
			)
		}},
		{name: "toml", decode: func(t *testing.T, out *dto.DTO) {
			t.Helper()
			require.NoError(
				t,
				toml.Unmarshal(
					[]byte(
						"[spanAttributes]\nrequestHeaders = [\"x-tenant-id\", \"X-Client\"]\nflagMetadata = [\"team\"]\n",
					),
					out,
				),
			)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got dto.DTO

			tt.decode(t, &got)
			assert.Equal(t, want, got.SpanAttributes)

			flag := got.Convert()
			assert.Equal(t, want, flag.SpanAttributes)
			assert.Equal(t, want, dto.ConvertInternalFlagToDto(&flag).SpanAttributes)
		})
	}
}
