package flagsource_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	connSrc           = "src"
	tomlKey           = "a.toml"
	setKey            = "sets/a.yaml"
	flagFileKey       = "f.yaml"
	problemWrongType  = "wrong type"
	problemNullAPIKey = "apiKeys must not contain a null entry"
)

func TestDecodeSetFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		body           string
		want           *flagsource.SetFile
		wantProblem    string
		wantInvalidKey bool
	}{
		{
			name: "a full file",
			body: "name: shop\napiKeys: [k1, k2]\nflags:\n  - {key: f.yaml}\n  - {prefix: dir/, connection: other}\n" +
				"segments:\n  - {key: s.json}\n",
			want: &flagsource.SetFile{
				Name: "shop", APIKeys: []string{"k1", "k2"},
				Flags:    []flagsource.Entry{{Key: flagFileKey}, {Prefix: "dir/", Connection: "other"}},
				Segments: []flagsource.Entry{{Key: "s.json"}},
			},
		},
		{
			name: "absent apiKeys decodes nil",
			body: "flags:\n  - {key: f.yaml}\n",
			want: &flagsource.SetFile{Flags: []flagsource.Entry{{Key: flagFileKey}}},
		},
		{
			name: "explicit public true",
			body: "public: true\nflags:\n  - {key: f.yaml}\n",
			want: &flagsource.SetFile{Flags: []flagsource.Entry{{Key: flagFileKey}}, Public: true},
		},
		{
			name: "apiKeys null decodes nil",
			body: "apiKeys: null\nflags:\n  - {key: f.yaml}\n",
			want: &flagsource.SetFile{Flags: []flagsource.Entry{{Key: flagFileKey}}},
		},
		{
			name: "apiKeys empty list decodes nil",
			body: "apiKeys: []\nflags:\n  - {key: f.yaml}\n",
			want: &flagsource.SetFile{Flags: []flagsource.Entry{{Key: flagFileKey}}},
		},
		{
			name:           "public wrong type string yes",
			body:           "public: \"yes\"\n",
			wantProblem:    problemWrongType,
			wantInvalidKey: true,
		},
		{
			name:           "public wrong type string true",
			body:           "public: \"true\"\n",
			wantProblem:    problemWrongType,
			wantInvalidKey: true,
		},
		{
			name:           "public wrong type int",
			body:           "public: 1\n",
			wantProblem:    problemWrongType,
			wantInvalidKey: true,
		},
		{
			name: "public null decodes false",
			body: "public: null\nflags:\n  - {key: f.yaml}\n",
			want: &flagsource.SetFile{Flags: []flagsource.Entry{{Key: flagFileKey}}, Public: false},
		},
		{
			name:           "apiKeys tilde null",
			body:           "apiKeys: [~]\n",
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys bare dash null",
			body:           "apiKeys:\n  -\n",
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys literal null",
			body:           "apiKeys: [null]\n",
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys mixed null",
			body:           "apiKeys: [k1, ~]\n",
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys json null",
			body:           `{"apiKeys":[null]}`,
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys empty string",
			body:           "apiKeys: [\"\"]\n",
			wantProblem:    "apiKeys must not contain an empty key",
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys mixed empty string",
			body:           "apiKeys: [k1, \"\"]\n",
			wantProblem:    "apiKeys must not contain an empty key",
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys int entry",
			body:           "apiKeys: [123]\n",
			wantProblem:    "apiKeys entries must be strings",
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys bool entry",
			body:           "apiKeys: [true]\n",
			wantProblem:    "apiKeys entries must be strings",
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys alias to null",
			body:           "name: &n ~\napiKeys: [*n]\n",
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{
			name:           "apiKeys via merge key with null",
			body:           "base: &b\n  apiKeys: [null]\n<<: *b\n",
			wantProblem:    problemNullAPIKey,
			wantInvalidKey: true,
		},
		{name: "empty", body: "", wantProblem: "the file is empty"},
		{name: "unknown field", body: "flagz: []\n", wantProblem: "line 1: unknown field"},
		{name: "wrong type", body: "apiKeys: 3\n", wantProblem: problemWrongType, wantInvalidKey: true},
		{name: "syntax", body: "a: [b\n", wantProblem: "syntax error"},
		{name: "two documents", body: "name: a\n---\nname: b\n", wantProblem: "more than one document"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := flagsource.DecodeSetFile([]byte(tt.body))
			if tt.wantProblem != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantProblem)
				assert.NotContains(t, err.Error(), "k1", "an error holds no text of the file")
				assert.Equal(t, tt.wantInvalidKey, errors.Is(err, flagsource.ErrInvalidAPIKeys))

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestFormatOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		key        string
		kind       string
		wantFormat string
		wantOK     bool
	}{
		{key: "a.yaml", kind: flagspec.KindFlags, wantFormat: flagspec.FormatYAML, wantOK: true},
		{key: "a.YML", kind: flagspec.KindSegments, wantFormat: flagspec.FormatYAML, wantOK: true},
		{key: "dir/a.json", kind: flagsource.KindSetFile, wantFormat: flagspec.FormatJSON, wantOK: true},
		{key: tomlKey, kind: flagspec.KindFlags, wantFormat: flagspec.FormatTOML, wantOK: true},
		{key: tomlKey, kind: flagspec.KindSegments, wantFormat: flagspec.FormatTOML},
		{key: tomlKey, kind: flagsource.KindSetFile, wantFormat: flagspec.FormatTOML},
		{key: "a.txt", kind: flagspec.KindFlags},
		{key: "noext", kind: flagspec.KindFlags},
	}

	for _, tt := range tests {
		t.Run(tt.key+"/"+tt.kind, func(t *testing.T) {
			t.Parallel()

			format, ok := flagsource.FormatOf(tt.key, tt.kind)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantFormat, format)
		})
	}
}

func TestRef_String(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "src/sets/a.yaml", flagsource.Ref{Connection: connSrc, Key: setKey}.String())
	assert.Equal(t, "the flags section of the bootstrap file", flagsource.BootstrapRef().String())
}

func TestScope(t *testing.T) {
	t.Parallel()

	scope := flagsource.Scope{Connection: connSrc, Prefix: "sets/"}

	tests := []struct {
		name string
		ref  flagsource.Ref
		want bool
	}{
		{name: "below the prefix", ref: flagsource.Ref{Connection: connSrc, Key: setKey}, want: true},
		{name: "another prefix", ref: flagsource.Ref{Connection: connSrc, Key: "other/a.yaml"}},
		{name: "another connection", ref: flagsource.Ref{Connection: "b", Key: setKey}},
		{name: "the bootstrap flag set", ref: flagsource.BootstrapRef()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, scope.Contains(tt.ref))
		})
	}

	assert.True(t, flagsource.Scope{Connection: connSrc}.Contains(flagsource.Ref{Connection: connSrc, Key: "x"}))
	assert.Equal(t, "src/sets/", scope.String())
}

// A scope with a key is the one flag set file: no other key is in it, not even one that starts with the key.
func TestScope_Key(t *testing.T) {
	t.Parallel()

	scope := flagsource.Scope{Connection: connSrc, Key: setKey}

	tests := []struct {
		name string
		ref  flagsource.Ref
		want bool
	}{
		{name: "the key", ref: flagsource.Ref{Connection: connSrc, Key: setKey}, want: true},
		{name: "a longer key", ref: flagsource.Ref{Connection: connSrc, Key: setKey + ".bak"}},
		{name: "another connection", ref: flagsource.Ref{Connection: "b", Key: setKey}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, scope.Contains(tt.ref))
		})
	}

	assert.Equal(t, "src/sets/a.yaml", scope.String())
}

func TestShownAndLabel(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("é", 500)

	tests := []struct {
		name      string
		text      string
		wantShown string
		wantLabel string
	}{
		{name: "plain", text: setKey, wantShown: `"` + setKey + `"`, wantLabel: setKey},
		{name: "newline", text: "a\nb", wantShown: `"ab"`, wantLabel: `a\nb`},
		{name: "escape and NUL", text: "a\x1b[0m\x00b", wantShown: `"a[0mb"`, wantLabel: `a\x1b[0m\x00b`},
		{name: "bidi mark", text: "a\u202eb", wantShown: `"ab"`, wantLabel: "a\\u202eb"},
		{name: "quote", text: `a"b`, wantShown: `"a\"b"`, wantLabel: `a"b`},
		{name: "empty", text: "", wantShown: `""`, wantLabel: ""},
		{
			name: "long", text: long, wantShown: `"` + strings.Repeat("é", flagsource.MaxShown) + `"...`,
			wantLabel: strings.Repeat("é", flagsource.MaxLabel) + "...",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantShown, flagsource.Shown(tt.text))
			assert.Equal(t, tt.wantLabel, flagsource.Label(tt.text))
		})
	}
}

func TestProblemf(t *testing.T) {
	t.Parallel()

	assert.EqualError(t, flagsource.Problemf("line %d", 3), "line 3")
}
