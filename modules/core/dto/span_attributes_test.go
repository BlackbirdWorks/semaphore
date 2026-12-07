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

const (
	headerTenant = "x-tenant-id"
	pathBogus    = "f.spanAttributes.bogus"
)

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

// A key that the spanAttributes of a flag do not have does not stop the file: the flag loads in each format, its known
// keys work, and the key is ignored.
func TestConvertToFlagStruct_SpanAttributesUnknownKeyIsIgnored(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		body   string
	}{
		{
			name: formatYAML, format: formatYAML,
			body: "f:\n  spanAttributes:\n    requestHeader: [x]\n    requestHeaders: [x-tenant-id]\n",
		},
		{
			name: formatJSON, format: formatJSON,
			body: `{"f":{"spanAttributes":{"requestHeader":["x"],"requestHeaders":["x-tenant-id"]}}}`,
		},
		{
			name: formatTOML, format: formatTOML,
			body: "[f.spanAttributes]\nrequestHeader = [\"x\"]\nrequestHeaders = [\"x-tenant-id\"]\n",
		},
		{
			name: "toml inline table", format: formatTOML,
			body: "[f]\nspanAttributes = { requestHeader = [\"x\"], requestHeaders = [\"x-tenant-id\"] }\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := dto.ConvertToFlagStruct([]byte(tt.body), tt.format)
			require.NoError(t, err)
			require.Contains(t, flags, "f")
			require.NotNil(t, flags["f"].SpanAttributes)
			assert.Equal(t, []string{headerTenant}, flags["f"].SpanAttributes.RequestHeaders)
		})
	}
}

// What the file has for the block besides known keys: an empty block, null, a known key of the wrong type (a file
// that does not decode, as on any other field), and a YAML merge key.
func TestConvertToFlagStruct_SpanAttributesOtherShapes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		format     string
		body       string
		wantErr    string
		wantHeader []string
		wantNil    bool
	}{
		{name: "yaml empty block", format: formatYAML, body: "f:\n  spanAttributes:\n", wantNil: true},
		{name: "yaml empty mapping", format: formatYAML, body: "f:\n  spanAttributes: {}\n"},
		{name: "yaml null", format: formatYAML, body: "f:\n  spanAttributes: null\n", wantNil: true},
		{name: "json empty", format: formatJSON, body: `{"f":{"spanAttributes":{}}}`},
		{name: "json null", format: formatJSON, body: `{"f":{"spanAttributes":null}}`, wantNil: true},
		{name: "toml empty table", format: formatTOML, body: "[f.spanAttributes]\n"},
		{
			name: "yaml wrong type", format: formatYAML, body: "f:\n  spanAttributes:\n    requestHeaders: 5\n",
			wantErr: "cannot unmarshal",
		},
		{
			name: "json wrong type", format: formatJSON, body: `{"f":{"spanAttributes":{"requestHeaders":5}}}`,
			wantErr: "JSON number into Go []string",
		},
		{
			name: "toml wrong type", format: formatTOML, body: "[f.spanAttributes]\nrequestHeaders = 5\n",
			wantErr: "cannot decode",
		},
		{
			name: "yaml merge key", format: formatYAML,
			body: "base: &b\n  requestHeaders: [x-tenant-id]\n  requestHeadre: [x]\n" +
				"f:\n  spanAttributes:\n    <<: *b\n",
			wantHeader: []string{headerTenant},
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

			got := flags["f"].SpanAttributes
			if tt.wantNil {
				assert.Nil(t, got)

				return
			}

			require.NotNil(t, got)
			assert.Equal(t, tt.wantHeader, got.RequestHeaders)
		})
	}
}

// The keys of the block that a TOML file has and the block does not, as the relay reports them: TOML is the one format
// whose reader names no unknown field, so this is its report.
func TestUnknownSpanKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want []string
	}{
		{name: "none", body: "[f.spanAttributes]\nrequestHeaders = [\"a\"]\nflagMetadata = [\"b\"]\n"},
		{name: "no block", body: "[f]\nlater = 1\n"},
		{
			name: "table",
			body: "[f.spanAttributes]\nrequestHeader = [\"a\"]\n",
			want: []string{"f.spanAttributes.requestHeader"},
		},
		{
			name: "table in two parts", body: "[f]\n[f.spanAttributes]\nbogus = 1\n",
			want: []string{pathBogus},
		},
		{
			name: "inline table", body: "[f]\nspanAttributes = { requestHeaders = [\"x\"], bogus = 1 }\n",
			want: []string{pathBogus},
		},
		{name: "dotted key", body: "[f]\nspanAttributes.bogus = 1\n", want: []string{pathBogus}},
		{name: "dotted key at the root", body: "f.spanAttributes.bogus = 1\n", want: []string{pathBogus}},
		{name: "sub-table", body: "[f.spanAttributes.bogus]\na = 1\n", want: []string{pathBogus}},
		{name: "flag in an inline table", body: "f = { spanAttributes = { bogus = 1 } }\n", want: []string{pathBogus}},
		{
			name: "quoted table name", body: "[f.\"spanAttributes\"]\nbogus = 1\n",
			want: []string{pathBogus},
		},
		{
			name: "table name with a Unicode escape", body: "[f.\"spanAttribut\\u0065s\"]\nbogus = 1\n",
			want: []string{pathBogus},
		},
		{
			name: "key with a Unicode escape", body: "[f.spanAttributes]\n\"bogu\\u0073\" = 1\n",
			want: []string{pathBogus},
		},
		{name: "mixed case block", body: "[f.SPANATTRIBUTES]\nbogus = 1\n", want: []string{pathBogus}},
		{name: "mixed case known key is read by the library", body: "[f.spanAttributes]\nRequestHeaders = [\"a\"]\n"},
		{
			name: "two flags, sorted, once",
			body: "[b.spanAttributes]\nz = 1\n[a.spanAttributes]\nz = 1\ny = 1\n[a.spanAttributes]\n",
			want: []string{"a.spanAttributes.y", "a.spanAttributes.z", "b.spanAttributes.z"},
		},
		{name: "the metadata of a flag is not the block", body: "[f.metadata.spanAttributes]\nbogus = 1\n"},
		{name: "a flag named spanAttributes", body: "[spanAttributes]\nbogus = 1\n"},
		{
			name: "a value is never reported",
			body: "[f.spanAttributes]\nbogus = \"secret\"\n",
			want: []string{pathBogus},
		},
		{
			name: "a file that does not parse", body: "[f.spanAttributes]\nbogus = 1\n[f\n",
			want: []string{pathBogus},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := dto.UnknownSpanKeys([]byte(tt.body))
			assert.Equal(t, tt.want, got)

			for _, path := range got {
				assert.NotContains(t, path, "secret")
			}
		})
	}
}
