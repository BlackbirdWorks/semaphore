package buildtags_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/tools/lint/buildtags"
)

func TestCustom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  string
		want []string
	}{
		{name: "no constraint", src: "package a\n", want: nil},
		{name: "one custom tag", src: "//go:build docker\n\npackage a\n", want: []string{"docker"}},
		{name: "tab after build", src: "//go:build\tdocker\n\npackage a\n", want: []string{"docker"}},
		{name: "several spaces", src: "//go:build   docker && bench\n\npackage a\n", want: []string{"docker", "bench"}},
		{name: "leading space before slashes", src: "  //go:build docker\n\npackage a\n", want: []string{"docker"}},
		{name: "release tag", src: "//go:build go1.23\n\npackage a\n", want: nil},
		{
			name: "automatic tags",
			src:  "//go:build linux && (amd64 || arm64) && cgo && unix && !race\n\npackage a\n",
			want: nil,
		},
		{name: "ignore", src: "//go:build ignore\n\npackage main\n", want: nil},
		{name: "mixed", src: "//go:build !windows && go1.21 && pgo\n\npackage a\n", want: []string{"pgo"}},
		{name: "negated custom", src: "//go:build !docker\n\npackage a\n", want: []string{"docker"}},
		{name: "repeated tag once", src: "//go:build docker || !docker\n\npackage a\n", want: []string{"docker"}},
		{name: "after the package clause is no constraint", src: "package a\n\n//go:build docker\n", want: nil},
		{
			name: "block comment with package before a custom tag",
			src:  "/*\npackage fake\n*/\n//go:build docker\n\npackage a\n",
			want: []string{"docker"},
		},
		{
			name: "line comment with package before a custom tag",
			src:  "// package fake\n//go:build docker\n\npackage a\n",
			want: []string{"docker"},
		},
		{
			name: "build line inside a block comment is ignored",
			src:  "/*\n//go:build docker\n*/\n\npackage a\n",
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := buildtags.Custom([]byte(tt.src))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCustomBadLine(t *testing.T) {
	t.Parallel()

	_, err := buildtags.Custom([]byte("//go:build docker &&\n\npackage a\n"))
	require.Error(t, err)
}
