package plainversion_test

import (
	"testing"

	"github.com/blang/semver/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/plainversion"
)

// FuzzParse holds Parse to semver.Make: whatever the library accepts, Parse accepts with the same version (a prerelease
// it cannot keep is Unsupported, never Invalid), and whatever the library rejects, Parse rejects or leaves to it.
// The versions that Parse accepts order as the library orders them, antisymmetrically, and equal themselves.
func FuzzParse(f *testing.F) {
	for _, seed := range [][2]string{
		{"1.2.3", "1.2.4"},
		{"0.0.0", "0.0.1"},
		{"1.0.0-alpha", "1.0.0-alpha.1"},
		{"1.0.0-alpha.beta", "1.0.0-beta"},
		{"1.0.0-rc.1+build.5", "1.0.0-rc.1"},
		{"1.0.0-a.b.c.d.e", "1.0.0-0.0.0.0.0"},
		{"01.2.3", "1.02.3"},
		{"1.2", "1.2.3.4"},
		{"18446744073709551615.0.0", "18446744073709551616.0.0"},
		{"1.0.0-", "1.0.0+"},
		{"1.0.0-01", "1.0.0-0a"},
		{"v1.2.3", " 1.2.3"},
		{"1.2.3+a..b", "1.2.3-a..b"},
		{"1.0.0-ALPHA", "1.0.0-alpha.Beta-1"},
	} {
		f.Add(seed[0], seed[1])
	}

	f.Fuzz(func(t *testing.T, left, right string) {
		var preLeft, preRight [plainversion.MaxPrerelease]semver.PRVersion

		gotLeft, resultLeft := plainversion.Parse(left, &preLeft)
		gotRight, resultRight := plainversion.Parse(right, &preRight)

		for _, row := range []struct {
			raw    string
			got    semver.Version
			result plainversion.Result
		}{{left, gotLeft, resultLeft}, {right, gotRight, resultRight}} {
			want, err := semver.Make(row.raw)

			switch row.result {
			case plainversion.Valid:
				require.NoError(t, err, "Parse accepts %q that semver.Make rejects", row.raw)
				assert.Zero(t, want.Compare(row.got), "versions differ for %q", row.raw)
				assert.Equal(t, want.Pre, row.got.Pre, "prerelease differs for %q", row.raw)
			case plainversion.Invalid:
				require.Error(t, err, "Parse rejects %q that semver.Make accepts", row.raw)
			case plainversion.Unsupported:
			default:
				require.Fail(t, "unknown result", "%d", row.result)
			}
		}

		if resultLeft != plainversion.Valid || resultRight != plainversion.Valid {
			return
		}

		wantLeft, errLeft := semver.Make(left)
		wantRight, errRight := semver.Make(right)

		require.NoError(t, errLeft)
		require.NoError(t, errRight)
		assert.Equal(t, wantLeft.Compare(wantRight), gotLeft.Compare(gotRight),
			"the order of %q and %q differs from the library's", left, right)

		assert.Equal(t, -gotLeft.Compare(gotRight), gotRight.Compare(gotLeft), "compare is not antisymmetric")
		same := gotLeft
		assert.Zero(t, gotLeft.Compare(same), "a version differs from itself")
	})
}
