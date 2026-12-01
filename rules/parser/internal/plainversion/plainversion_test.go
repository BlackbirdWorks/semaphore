package plainversion_test

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/blang/semver/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/plainversion"
)

func TestParse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		raw        string
		want       semver.Version
		wantResult plainversion.Result
	}{
		{
			name:       "plain",
			raw:        "1.2.3",
			want:       semver.Version{Major: 1, Minor: 2, Patch: 3},
			wantResult: plainversion.Valid,
		},
		{name: "zero", raw: "0.0.0", wantResult: plainversion.Valid},
		{
			name: "several digits", raw: "10.20.30",
			want: semver.Version{Major: 10, Minor: 20, Patch: 30}, wantResult: plainversion.Valid,
		},
		{
			name:       "largest number",
			raw:        "18446744073709551615.0.1",
			want:       semver.Version{Major: 18446744073709551615, Patch: 1},
			wantResult: plainversion.Valid,
		},
		{name: "number too large", raw: "18446744073709551616.0.1"},
		{
			name:       "build metadata is validated and dropped",
			raw:        "1.2.3+b.5",
			want:       semver.Version{Major: 1, Minor: 2, Patch: 3},
			wantResult: plainversion.Valid,
		},
		{
			name:       "build with dashes",
			raw:        "1.2.3+a-b.c",
			want:       semver.Version{Major: 1, Minor: 2, Patch: 3},
			wantResult: plainversion.Valid,
		},
		{
			name: "build of a dash", raw: "1.2.3+-",
			want: semver.Version{Major: 1, Minor: 2, Patch: 3}, wantResult: plainversion.Valid,
		},
		{name: "empty build", raw: "1.2.3+"},
		{name: "build ends with a dot", raw: "1.2.3+a."},
		{name: "build starts with a dot", raw: "1.2.3+.a"},
		{name: "empty build identifier", raw: "1.2.3+a..b"},
		{name: "two builds", raw: "1.2.3+a+b"},
		{name: "underscore in build", raw: "1.2.3+a_b"},
		{name: "non-ASCII build", raw: "1.2.3+é"},
		{name: "build in the minor", raw: "1+a.2.3"},
		{
			name: "prerelease", raw: "1.2.3-alpha.1",
			want: semver.Version{
				Major: 1, Minor: 2, Patch: 3,
				Pre: []semver.PRVersion{{VersionStr: "alpha"}, {VersionNum: 1, IsNum: true}},
			},
			wantResult: plainversion.Valid,
		},
		{
			name: "prerelease and build", raw: "1.2.3-alpha-1+b",
			want:       semver.Version{Major: 1, Minor: 2, Patch: 3, Pre: []semver.PRVersion{{VersionStr: "alpha-1"}}},
			wantResult: plainversion.Valid,
		},
		{
			name: "prerelease of four identifiers", raw: "1.2.3-a.b.c.d",
			want: semver.Version{
				Major: 1, Minor: 2, Patch: 3,
				Pre: []semver.PRVersion{{VersionStr: "a"}, {VersionStr: "b"}, {VersionStr: "c"}, {VersionStr: "d"}},
			},
			wantResult: plainversion.Valid,
		},
		{
			name: "prerelease of five identifiers is left to semver", raw: "1.2.3-a.b.c.d.e",
			want: semver.Version{Major: 1, Minor: 2, Patch: 3}, wantResult: plainversion.Unsupported,
		},
		{name: "empty prerelease", raw: "1.2.3-"},
		{name: "empty prerelease identifier", raw: "1.2.3-a..b"},
		{name: "leading zero in a numeric prerelease", raw: "1.2.3-01"},
		{name: "invalid character in a prerelease", raw: "1.2.3-a_b"},
		{name: "number too large in a prerelease", raw: "1.2.3-18446744073709551616"},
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
		{name: "v prefix and prerelease", raw: "v1.2.3-beta.1+build5"},
		{name: "leading space", raw: " 1.2.3"},
		{name: "trailing space", raw: "1.2.3 "},
		{name: "non-ASCII digit", raw: "1.2.٣"},
		{name: "minus sign", raw: "-1.2.3"},
		{name: "plus sign", raw: "+1.2.3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var pre [plainversion.MaxPrerelease]semver.PRVersion

			got, result := plainversion.Parse(tt.raw, &pre)
			assert.Equal(t, tt.wantResult, result)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestParse_WithoutRoom checks that a version with a prerelease is left to semver when Parse is given no buffer, and
// that the others do not need one.
func TestParse_WithoutRoom(t *testing.T) {
	t.Parallel()

	_, result := plainversion.Parse("1.2.3-beta", nil)
	assert.Equal(t, plainversion.Unsupported, result)

	ver, result := plainversion.Parse("1.2.3+build", nil)
	assert.Equal(t, plainversion.Valid, result)
	assert.Equal(t, semver.Version{Major: 1, Minor: 2, Patch: 3}, ver)

	_, result = plainversion.Parse("v1.2.3", nil)
	assert.Equal(t, plainversion.Invalid, result)
}

// TestParse_AgreesWithSemver checks that Parse decides what semver.Make decides, and returns the same version: the
// same numbers and the same prerelease, so that Compare gives the same answer.
func TestParse_AgreesWithSemver(t *testing.T) {
	t.Parallel()

	const randomInputs = 200000

	rnd := rand.New(rand.NewSource(1))

	// seeded random strings over the characters that matter to the parser
	const alphabet = "0123456789..++--aZ_0"

	other := semver.Version{
		Major: 1,
		Minor: 2,
		Patch: 3,
		Pre:   []semver.PRVersion{{VersionStr: "beta"}, {VersionNum: 2, IsNum: true}},
	}

	for range randomInputs {
		b := make([]byte, rnd.Intn(16))
		for j := range b {
			b[j] = alphabet[rnd.Intn(len(alphabet))]
		}

		input := string(b)

		var pre [plainversion.MaxPrerelease]semver.PRVersion

		got, result := plainversion.Parse(input, &pre)
		want, err := semver.Make(input)

		switch result {
		case plainversion.Valid:
			require.NoError(t, err, "%q: accepted but semver.Make fails", input)
			assert.Equal(t, want.Compare(other), got.Compare(other), "%q", input)
			assert.Equal(t, want.Compare(semver.Version{}), got.Compare(semver.Version{}), "%q", input)
			assert.Equal(t, want.Major, got.Major, "%q", input)
			assert.Equal(t, want.Minor, got.Minor, "%q", input)
			assert.Equal(t, want.Patch, got.Patch, "%q", input)
			assert.Equal(t, want.Pre, got.Pre, "%q", input)
		case plainversion.Invalid:
			require.Error(t, err, "%q: rejected but semver.Make accepts", input)
		case plainversion.Unsupported:
			assert.GreaterOrEqual(t, strings.Count(input, "."), plainversion.MaxPrerelease+2, "%q", input)
		}
	}
}
