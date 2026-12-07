package flagruntime_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// A misspelled key under the spanAttributes of a flag does not cost the flag set a flag: warm, an edit of another flag
// of the same file is served; cold, the set is ready with its flags. The key is reported in the status of the object
// (which the relay logs once per change) in every format of a flag file.
func TestBuilder_SpanAttributesUnknownKeyKeepsTheFlags(t *testing.T) {
	t.Parallel()

	const (
		wantPath = "y.spanAttributes.requestHeader"
		yamlTail = "y:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n  spanAttributes:\n" +
			"    requestHeader: [secret]\n    requestHeaders: [x-a]\n"
		tomlTail = "[y.variations]\nv = 1\n[y.defaultRule]\nvariation = \"v\"\n"
	)

	tests := []struct {
		name   string
		format string
		text   func(value int) []byte
		want   []string
	}{
		{
			name: "yaml", format: flagspec.FormatYAML, want: []string{wantPath},
			text: func(value int) []byte { return append(flagsYAML(value, "x"), yamlTail...) },
		},
		{
			name: "json", format: flagspec.FormatJSON, want: []string{wantPath},
			text: func(value int) []byte { return jsonFlags(value, `"requestHeader":["secret"]`) },
		},
		{
			name: "toml", format: flagspec.FormatTOML, want: []string{wantPath},
			text: func(value int) []byte {
				return tomlFlags(value, tomlTail+
					"[y.spanAttributes]\nrequestHeader = [\"secret\"]\nrequestHeaders = [\"x-a\"]\n")
			},
		},
		{
			name: "toml inline table", format: flagspec.FormatTOML, want: []string{wantPath},
			text: func(value int) []byte {
				return tomlFlags(
					value,
					tomlTail+"[y]\nspanAttributes = { requestHeader = [\"secret\"], requestHeaders = [\"x-a\"] }\n",
				)
			},
		},
		{
			name: "toml table name with a Unicode escape", format: flagspec.FormatTOML, want: []string{wantPath},
			text: func(value int) []byte {
				return tomlFlags(
					value,
					tomlTail+"[y.\"spanAttribut\\u0065s\"]\nrequestHeader = [\"secret\"]\nrequestHeaders = [\"x-a\"]\n",
				)
			},
		},
		{
			name: "toml with right keys reports nothing", format: flagspec.FormatTOML,
			text: func(value int) []byte {
				return tomlFlags(value, tomlTail+"[y.spanAttributes]\nrequestHeaders = [\"x-a\"]\n")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			build := func(builder *flagruntime.Builder, gen uint64, value int, text func(int) []byte) *flagruntime.Built {
				raw := text(value)
				flagsObject := flagruntime.Object{
					Kind: flagruntime.KindFlags, Format: tt.format,
					Checksum: flagspec.ChecksumOf(raw).Value, Bytes: raw,
				}

				built, err := builder.Build(t.Context(), content(gen, objs{
					"a": flagsObject, setsName: setsObj(t, fset("s", src("a"), keyA)),
				}))
				require.NoError(t, err)

				builder.Commit(built)

				return built
			}

			// cold: a restart with the typo in the file
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			cold := build(builder, 1, 1, tt.text)
			status := cold.Runtime.Status.Objects["a"]
			require.NotNil(t, status)
			assert.Equal(t, flagruntime.ObjectOK, status.State)
			assert.Equal(t, tt.want, status.UnknownFieldPaths)
			assert.Equal(t, len(tt.want), status.UnknownFields)
			assert.Empty(t, status.Rejected)
			assert.Equal(t, []string{"x", "y"}, flagNames(cold.Runtime.FlagSets["s"]))
			assert.EqualValues(t, 1, value(cold.Runtime.FlagSets["s"], "x"))
			assertKnownKeyWorks(t, cold.Runtime.FlagSets["s"])

			for _, path := range status.UnknownFieldPaths {
				assert.NotContains(t, path, "secret")
			}

			// warm: an edit of the other flag of the same file is served
			warm := build(builder, 2, 2, tt.text)
			assert.Equal(t, flagruntime.ObjectOK, warm.Runtime.Status.Objects["a"].State)
			assert.Equal(t, tt.want, warm.Runtime.Status.Objects["a"].UnknownFieldPaths)
			assert.Equal(t, []string{"x", "y"}, flagNames(warm.Runtime.FlagSets["s"]))
			assert.EqualValues(t, 2, value(warm.Runtime.FlagSets["s"], "x"), "an edit of the file is served")
			assertKnownKeyWorks(t, warm.Runtime.FlagSets["s"])
		})
	}
}

func jsonFlags(value int, spanKey string) []byte {
	return []byte(`{"x":{"variations":{"v":` + strconv.Itoa(value) + `},"defaultRule":{"variation":"v"}},` +
		`"y":{"variations":{"v":1},"defaultRule":{"variation":"v"},"spanAttributes":{` + spanKey +
		`,"requestHeaders":["x-a"]}}}`)
}

func tomlFlags(value int, tail string) []byte {
	return []byte("[x.variations]\nv = " + strconv.Itoa(value) + "\n[x.defaultRule]\nvariation = \"v\"\n" + tail)
}

// assertKnownKeyWorks checks that the known key of the block of flag y reached the flag.
func assertKnownKeyWorks(t *testing.T, set *flagruntime.FlagSet) {
	t.Helper()

	fl, ok := set.Flag("y")
	require.True(t, ok)

	require.NotNil(t, fl.SpanAttributes)
	assert.Equal(t, []string{"x-a"}, fl.SpanAttributes.RequestHeaders)
}
