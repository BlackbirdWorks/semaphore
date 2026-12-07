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

const headerTenant = "x-tenant-id"

// The span attributes of a flag are read from the three formats of a flag file, and converted both ways.
func TestDTO_SpanAttributes(t *testing.T) {
	t.Parallel()

	want := &spanattr.AttributeLists{
		RequestHeaders: []string{headerTenant, "X-Client"},
		FlagMetadata:   []string{"team"},
	}

	tests := []struct {
		decode func(t *testing.T, out *dto.DTO)
		name   string
	}{
		{name: formatYAML, decode: func(t *testing.T, out *dto.DTO) {
			t.Helper()
			require.NoError(
				t,
				yaml.Unmarshal(
					[]byte("spanAttributes:\n  requestHeaders: [x-tenant-id, X-Client]\n  flagMetadata: [team]\n"),
					out,
				),
			)
		}},
		{name: formatJSON, decode: func(t *testing.T, out *dto.DTO) {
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
		{name: formatTOML, decode: func(t *testing.T, out *dto.DTO) {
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

// A key that the spanAttributes of a flag do not have is refused in each format: it would drop a header or a metadata
// key from the spans without a word.
func TestConvertToFlagStruct_SpanAttributesUnknownKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		format     string
		body       string
		wantErr    string
		wantHeader []string
	}{
		{
			name: formatYAML, format: formatYAML, wantErr: `spanAttributes: unknown key "requestHeader"`,
			body: "f:\n  spanAttributes:\n    requestHeader: [x-tenant-id]\n",
		},
		{
			name: formatJSON, format: formatJSON, wantErr: `unknown object member name "requestHeader"`,
			body: `{"f":{"spanAttributes":{"requestHeader":["x-tenant-id"]}}}`,
		},
		{
			name: formatTOML, format: formatTOML, wantErr: `flag "f": spanAttributes: unknown key "requestHeader"`,
			body: "[f.spanAttributes]\nrequestHeader = [\"x-tenant-id\"]\n",
		},
		{
			name: "toml inline table", format: formatTOML, wantErr: `flag "f": spanAttributes: unknown key "bogus"`,
			body: "[f]\nspanAttributes = { requestHeaders = [\"x\"], bogus = 1 }\n",
		},
		{
			name: "yaml with the right keys", format: formatYAML, wantHeader: []string{headerTenant},
			body: "f:\n  spanAttributes:\n    requestHeaders: [x-tenant-id]\n",
		},
		{
			name: "json with the right keys", format: formatJSON, wantHeader: []string{headerTenant},
			body: `{"f":{"spanAttributes":{"requestHeaders":["x-tenant-id"]}}}`,
		},
		{
			name:       "toml with the right keys and another unknown key",
			format:     formatTOML,
			wantHeader: []string{headerTenant},
			body:       "[f]\nlater = 1\n[f.spanAttributes]\nrequestHeaders = [\"x-tenant-id\"]\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := dto.ConvertToFlagStruct([]byte(tt.body), tt.format)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantHeader, flags["f"].SpanAttributes.RequestHeaders)
		})
	}
}
