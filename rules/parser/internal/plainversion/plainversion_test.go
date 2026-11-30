package plainversion_test

import (
	"math/rand"
	"testing"

	"github.com/blang/semver/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/plainversion"
)

func TestParse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		raw    string
		want   semver.Version
		wantOK bool
	}{
		{name: "plain", raw: "1.2.3", want: semver.Version{Major: 1, Minor: 2, Patch: 3}, wantOK: true},
		{name: "zero", raw: "0.0.0", wantOK: true},
		{name: "several digits", raw: "10.20.30", want: semver.Version{Major: 10, Minor: 20, Patch: 30}, wantOK: true},
		{
			name:   "largest number",
			raw:    "18446744073709551615.0.1",
			want:   semver.Version{Major: 18446744073709551615, Patch: 1},
			wantOK: true,
		},
		{name: "number too large", raw: "18446744073709551616.0.1"},
		{
			name:   "build metadata is validated and dropped",
			raw:    "1.2.3+b.5",
			want:   semver.Version{Major: 1, Minor: 2, Patch: 3},
			wantOK: true,
		},
		{
			name:   "build with dashes",
			raw:    "1.2.3+a-b.c",
			want:   semver.Version{Major: 1, Minor: 2, Patch: 3},
			wantOK: true,
		},
		{name: "build of a dash", raw: "1.2.3+-", want: semver.Version{Major: 1, Minor: 2, Patch: 3}, wantOK: true},
		{name: "empty build", raw: "1.2.3+"},
		{name: "build ends with a dot", raw: "1.2.3+a."},
		{name: "build starts with a dot", raw: "1.2.3+.a"},
		{name: "empty build identifier", raw: "1.2.3+a..b"},
		{name: "two builds", raw: "1.2.3+a+b"},
		{name: "underscore in build", raw: "1.2.3+a_b"},
		{name: "non-ASCII build", raw: "1.2.3+é"},
		{name: "build in the minor", raw: "1+a.2.3"},
		{name: "prerelease is left to semver", raw: "1.2.3-alpha"},
		{name: "prerelease and build", raw: "1.2.3-alpha+b"},
		{name: "empty prerelease", raw: "1.2.3-"},
		{name: "two numbers", raw: "1.2"},
		{name: "one number", raw: "1"},
		{name: "empty", raw: ""},
		{name: "four numbers", raw: "1.2.3.4"},
		{name: "empty minor", raw: "1..3"},
		{name: "empty major", raw: ".2.3"},
		{name: "empty patch", raw: "1.2."},
		{name: "leading zero in major", raw: "01.2.3"},
		{name: "leading zero in minor", raw: "1.02.3"},
		{name: "leading zero in patch", raw: "1.2.03"},
		{name: "double zero", raw: "0.0.00"},
		{name: "v prefix", raw: "v1.2.3"},
		{name: "leading space", raw: " 1.2.3"},
		{name: "trailing space", raw: "1.2.3 "},
		{name: "non-ASCII digit", raw: "1.2.٣"},
		{name: "minus sign", raw: "-1.2.3"},
		{name: "plus sign", raw: "+1.2.3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := plainversion.Parse(tt.raw)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestParse_AgreesWithSemver checks that Parse accepts only what semver.Make accepts, and returns the same numbers.
func TestParse_AgreesWithSemver(t *testing.T) {
	t.Parallel()

	const randomInputs = 20000

	rnd := rand.New(rand.NewSource(1))

	// seeded random strings over the characters that matter to the parser
	const alphabet = "0123456789..++--aZ_"

	for range randomInputs {
		b := make([]byte, rnd.Intn(12))
		for j := range b {
			b[j] = alphabet[rnd.Intn(len(alphabet))]
		}

		input := string(b)

		got, ok := plainversion.Parse(input)
		if !ok {
			continue
		}

		want, err := semver.Make(input)
		require.NoError(t, err, "%q: accepted but semver.Make fails", input)
		assert.Empty(t, want.Pre, "%q", input)
		assert.Equal(t, semver.Version{Major: want.Major, Minor: want.Minor, Patch: want.Patch}, got, "%q", input)
	}
}
