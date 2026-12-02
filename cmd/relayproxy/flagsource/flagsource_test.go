package flagsource_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	connSrc = "src"
	tomlKey = "a.toml"
	setKey  = "sets/a.yaml"
)

func TestDecodeSetFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		body        string
		want        *flagsource.SetFile
		wantProblem string
	}{
		{
			name: "a full file",
			body: "name: shop\napiKeys: [k1, k2]\nflags:\n  - {key: f.yaml}\n  - {prefix: dir/, connection: other}\n" +
				"segments:\n  - {key: s.json}\n",
			want: &flagsource.SetFile{
				Name: "shop", APIKeys: []string{"k1", "k2"},
				Flags:    []flagsource.Entry{{Key: "f.yaml"}, {Prefix: "dir/", Connection: "other"}},
				Segments: []flagsource.Entry{{Key: "s.json"}},
			},
		},
		{
			name: "no keys is a public flag set",
			body: "flags:\n  - {key: f.yaml}\n",
			want: &flagsource.SetFile{Flags: []flagsource.Entry{{Key: "f.yaml"}}},
		},
		{name: "empty", body: "", wantProblem: "the file is empty"},
		{name: "unknown field", body: "flagz: []\n", wantProblem: "line 1: unknown field"},
		{name: "wrong type", body: "apiKeys: 3\n", wantProblem: "wrong type"},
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
		{key: "a.yaml", kind: controlplane.KindFlags, wantFormat: controlplane.FormatYAML, wantOK: true},
		{key: "a.YML", kind: controlplane.KindSegments, wantFormat: controlplane.FormatYAML, wantOK: true},
		{key: "dir/a.json", kind: flagsource.KindSetFile, wantFormat: controlplane.FormatJSON, wantOK: true},
		{key: tomlKey, kind: controlplane.KindFlags, wantFormat: controlplane.FormatTOML, wantOK: true},
		{key: tomlKey, kind: controlplane.KindSegments, wantFormat: controlplane.FormatTOML},
		{key: tomlKey, kind: flagsource.KindSetFile, wantFormat: controlplane.FormatTOML},
		{key: "a.txt", kind: controlplane.KindFlags},
		{key: "noext", kind: controlplane.KindFlags},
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
