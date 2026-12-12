package dto_test

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

func TestNameYAMLFlags(t *testing.T) {
	t.Parallel()

	const (
		head   = "decoding the flags: yaml: unmarshal errors:\n"
		seqStr = "cannot unmarshal !!seq into string"
		badA   = "a:\n  version: [1]\n"
		badB   = "b:\n  version: [1]\n"
	)

	tests := []struct {
		name    string
		content string
		want    string
	}{
		{
			name:    "a repeated key and a bad flag: the library gives the repeat alone and it names no flag",
			content: "a:\n  version: \"1\"\na:\n  version: \"2\"\nb:\n  version: [1]\n",
			want:    head + "  line 3: mapping key \"a\" already defined at line 1",
		},
		{
			name:    "two bad flags are named in the order of the file",
			content: "zeta:\n  version: [1]\nalpha:\n  version: [2]\n",
			want: head + "  flag \"zeta\": line 2: " + seqStr + "\n" +
				"  flag \"alpha\": line 4: " + seqStr,
		},
		{
			name:    "one bad flag",
			content: "ok:\n  version: \"1\"\n" + badB,
			want:    head + "  flag \"b\": line 4: " + seqStr,
		},
		{
			name:    "two errors of one flag",
			content: "a:\n  version: [1]\n  variations: 1\nb:\n  version: 1\n",
			want: head + "  flag \"a\": line 2: " + seqStr + "\n" +
				"  flag \"a\": line 3: cannot unmarshal !!int `1` into map[string]*interface {}",
		},
		{
			name:    "a bad value in a top-level anchor names the key of the anchor",
			content: "x-base: &b\n  version: [1]\na:\n  <<: *b\n",
			want: head + "  flag \"x-base\": line 2: " + seqStr + "\n" +
				"  flag \"x-base\": line 2: " + seqStr,
		},
		{
			name:    "an anchor inside a flag, used by another, names the flag that holds it",
			content: "a:\n  variations: &v 1\nb:\n  variations: *v\n",
			want: head + "  flag \"a\": line 2: cannot unmarshal !!int `1` into map[string]*interface {}\n" +
				"  flag \"a\": line 2: cannot unmarshal !!int `1` into map[string]*interface {}",
		},
		{
			name:    "a top-level merge key names no flag",
			content: "x: &b\n  a:\n    version: [1]\n<<: *b\n",
			want:    head + "  line 3: " + seqStr,
		},
		{
			name:    "a key that is a number",
			content: "1:\n  version: [1]\n",
			want:    head + "  flag \"1\": line 2: " + seqStr,
		},
		{
			name:    "a key with a dot",
			content: "a.b:\n  version: [1]\n",
			want:    head + "  flag \"a.b\": line 2: " + seqStr,
		},
		{
			name:    "a key of more than 64 characters is cut",
			content: strings.Repeat("k", 70) + ":\n  version: [1]\n",
			want:    head + "  flag \"" + strings.Repeat("k", 63) + "…\": line 2: " + seqStr,
		},
		{
			name:    "a key with a quote and a line break is quoted on one line",
			content: "\"a\\\"b\\nc\":\n  version: [1]\n",
			want:    head + "  flag \"a\\\"b\\nc\": line 2: " + seqStr,
		},
		{
			name:    "only the first document is read",
			content: "a:\n  variations: 1\n---\nb:\n  variations: 1\n",
			want:    head + "  flag \"a\": line 2: cannot unmarshal !!int `1` into map[string]*interface {}",
		},
		{
			name:    "flags on one line",
			content: "a: {version: [1]}\nb: {version: [2]}\n",
			want:    head + "  flag \"a\": line 1: " + seqStr + "\n  flag \"b\": line 2: " + seqStr,
		},
		{
			name: "six bad flags: five are named and the sixth is counted",
			content: badA + badB + "c:\n  version: [1]\nd:\n  version: [1]\ne:\n  version: [1]\n" +
				"f:\n  version: [1]\n",
			want: head + "  flag \"a\": line 2: " + seqStr + "\n  flag \"b\": line 4: " + seqStr + "\n" +
				"  flag \"c\": line 6: " + seqStr + "\n  flag \"d\": line 8: " + seqStr + "\n" +
				"  flag \"e\": line 10: " + seqStr + "\n  and 1 more",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dto.ConvertToFlagStruct([]byte(tt.content), formatYAML)
			require.Error(t, err)
			assert.Equal(t, tt.want, err.Error())

			// the text is the same when the same bytes are read again
			_, again := dto.ConvertToFlagStruct([]byte(tt.content), formatYAML)
			require.Error(t, again)
			assert.Equal(t, err.Error(), again.Error())

			// the other entry: a tree made by the reader of the relay, with the failure of its decode
			var root yaml.Node

			require.NoError(t, yaml.Unmarshal([]byte(tt.content), &root))

			var flags map[string]dto.DTO

			named := dto.NameYAMLFlags(&root, yaml.Unmarshal([]byte(tt.content), &flags))
			assert.Equal(t, tt.want, dto.DecodeFlagsError(named).Error())
		})
	}
}

func TestNameYAMLFlags_Edges(t *testing.T) {
	t.Parallel()

	var typeErr *yaml.TypeError

	// a syntax error is no type error and names no flag
	_, syntax := dto.ConvertToFlagStruct([]byte("a:\n  version: [1]\nb: [\n"), formatYAML)
	require.Error(t, syntax)
	assert.Equal(t, "decoding the flags: yaml: line 3: did not find expected node content", syntax.Error())

	plain := io.EOF

	require.NoError(t, dto.NameYAMLFlags(&yaml.Node{}, nil))
	assert.Equal(t, plain, dto.NameYAMLFlags(&yaml.Node{}, plain))

	typed := &yaml.TypeError{Errors: []string{"line 1: x"}}
	assert.Equal(t, typed, dto.NameYAMLFlags(nil, typed))

	// a document that is not a mapping, and a message with no line, are left as they are
	var seq yaml.Node

	require.NoError(t, yaml.Unmarshal([]byte("- 1\n"), &seq))
	assert.Equal(t, typed, dto.NameYAMLFlags(&seq, typed))

	var mapping yaml.Node

	require.NoError(t, yaml.Unmarshal([]byte("a: 1\n"), &mapping))

	noLine := &yaml.TypeError{Errors: []string{"something", "line x: y", "line 1"}}
	assert.Equal(t, noLine, dto.NameYAMLFlags(&mapping, noLine))

	// the error of a named failure is still a type error
	var flags map[string]dto.DTO

	err := yaml.Unmarshal([]byte("a:\n  version: [1]\n"), &flags)
	named := dto.NameYAMLFlags(&mapping, err)
	require.ErrorAs(t, named, &typeErr)
	assert.Equal(t, []string{"flag \"a\": line 2: cannot unmarshal !!seq into string"}, typeErr.Errors)
}
