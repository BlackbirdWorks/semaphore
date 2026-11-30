package plainversion

import (
	"strconv"
	"strings"

	"github.com/blang/semver/v4"
)

// versionDots is the number of dots of a semantic version: the last number has no dot after it.
const versionDots = 2

// Parse parses "MAJOR.MINOR.PATCH" with optional "+build"
// metadata without allocating. It only accepts strings that semver.Make
// accepts, and returns the same Major, Minor and Patch with no prerelease;
// build metadata is validated but dropped since Compare ignores it. Anything
// else (prerelease, errors) reports false so the caller uses semver.Make.
func Parse(raw string) (semver.Version, bool) {
	var ver semver.Version

	core := raw
	if before, after, ok := strings.Cut(raw, "+"); ok {
		if !validBuild(after) {
			return ver, false
		}

		core = before
	}

	var nums [3]uint64
	for i := range nums {
		end := len(core)
		if i < versionDots {
			end = strings.IndexByte(core, '.')
			if end < 0 {
				return ver, false
			}
		}

		n, ok := parseVersionNumber(core[:end])
		if !ok {
			return ver, false
		}

		nums[i] = n
		if i < versionDots {
			core = core[end+1:]
		}
	}

	ver.Major, ver.Minor, ver.Patch = nums[0], nums[1], nums[2]

	return ver, true
}

// parseVersionNumber accepts a non-empty run of digits without leading
// zeroes that fits in a uint64, like semver.Parse does for a version number.
func parseVersionNumber(raw string) (uint64, bool) {
	if raw == "" || (len(raw) > 1 && raw[0] == '0') {
		return 0, false
	}

	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}

	n, err := strconv.ParseUint(raw, 10, 64)

	return n, err == nil
}

// validBuild reports whether build is dot separated, non-empty identifiers of
// [0-9A-Za-z-], the build metadata semver.Parse accepts.
func validBuild(build string) bool {
	start := 0

	for i := 0; i <= len(build); i++ {
		if i == len(build) || build[i] == '.' {
			if i == start {
				return false
			}

			start = i + 1

			continue
		}

		c := build[i]

		valid := c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '-'
		if !valid {
			return false
		}
	}

	return true
}
