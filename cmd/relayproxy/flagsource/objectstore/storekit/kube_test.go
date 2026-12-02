package storekit_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

func TestValidKubeNamespace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "a word", in: "default", want: true},
		{name: "digits and hyphens", in: "team-1", want: true},
		{name: "63 characters", in: strings.Repeat("a", 63), want: true},
		{name: "64 characters", in: strings.Repeat("a", 64)},
		{name: "an empty namespace", in: ""},
		{name: "upper case", in: "Team"},
		{name: "a dot", in: "a.b"},
		{name: "a leading hyphen", in: "-a"},
		{name: "a trailing hyphen", in: "a-"},
		{name: "an underscore", in: "a_b"},
		{name: "a slash", in: "x/y"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.ValidKubeNamespace(tt.in))
		})
	}
}

func TestValidKubeName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "a word", in: "flags", want: true},
		{name: "dots and hyphens", in: "flag-sets.v2", want: true},
		{name: "253 characters", in: strings.Repeat("a", 63) + strings.Repeat(".bbbb", 37) + ".cccc", want: true},
		{name: "254 characters", in: strings.Repeat("a", 63) + strings.Repeat(".bbbb", 38) + "c"},
		{name: "an empty ConfigMap name", in: ""},
		{name: "an empty label", in: "a..b"},
		{name: "a leading dot", in: ".a"},
		{name: "a trailing dot", in: "a."},
		{name: "a parent path", in: ".."},
		{name: "upper case", in: "Flags"},
		{name: "a slash", in: "x/y"},
		{name: "a hyphen at the end of a label", in: "a-.b"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.ValidKubeName(tt.in))
		})
	}
}
