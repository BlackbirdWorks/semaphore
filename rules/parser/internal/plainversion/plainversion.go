package plainversion

import (
	"strconv"
	"strings"

	"github.com/blang/semver/v4"
)

// versionDots is the number of dots of a semantic version: the last number has no dot after it.
const versionDots = 2

// Result is what Parse found.
type Result uint8

const (
	// Invalid means that semver.Make rejects the string.
	Invalid Result = iota
	// Valid means that semver.Make accepts the string and the version is the one Parse returned.
	Valid
	// Unsupported means that Parse did not decide: the string has a prerelease, and Parse was given no room for it or
	// the prerelease has more than MaxPrerelease identifiers. The caller uses semver.Make.
	Unsupported
)

// MaxPrerelease is the most prerelease identifiers that Parse keeps in the buffer that it is given.
const MaxPrerelease = 4

// Parse parses "MAJOR.MINOR.PATCH" with optional "-prerelease" and "+build" metadata without allocating, and decides
// what semver.Make decides: Valid for a string it accepts, with the same Major, Minor, Patch and Pre, and Invalid for
// one that it rejects. The build metadata is validated and dropped since Compare ignores it. The prerelease
// identifiers are kept in pre, which the caller owns, and the Pre of the version is a slice of it. With a nil pre, or a
// prerelease of more than MaxPrerelease identifiers, Parse reports Unsupported for a string that has a prerelease.
func Parse(raw string, pre *[MaxPrerelease]semver.PRVersion) (semver.Version, Result) {
	var ver semver.Version

	core, build, hasBuild := strings.Cut(raw, "+")
	if hasBuild && !validBuild(build) {
		return ver, Invalid
	}

	var nums [3]uint64

	for i := range nums {
		end := len(core)
		if i < versionDots {
			end = strings.IndexByte(core, '.')
			if end < 0 {
				return ver, Invalid
			}
		} else if k := strings.IndexByte(core, '-'); k >= 0 {
			// the patch number is followed by the prerelease
			end = k
		}

		n, ok := parseVersionNumber(core[:end])
		if !ok {
			return ver, Invalid
		}

		nums[i] = n
		if i < versionDots {
			core = core[end+1:]
		} else {
			core = core[end:]
		}
	}

	ver.Major, ver.Minor, ver.Patch = nums[0], nums[1], nums[2]

	if core == "" {
		return ver, Valid
	}

	// core is now "-" and the prerelease
	return parsePrerelease(ver, core[1:], pre)
}

func parsePrerelease(ver semver.Version, text string, pre *[MaxPrerelease]semver.PRVersion) (semver.Version, Result) {
	if pre == nil || strings.Count(text, ".") >= MaxPrerelease {
		// decided by semver.Make, which also reports an invalid prerelease
		return ver, Unsupported
	}

	count := 0

	for {
		id, rest, more := strings.Cut(text, ".")

		part, ok := parseIdentifier(id)
		if !ok {
			return semver.Version{}, Invalid
		}

		pre[count] = part
		count++

		if !more {
			break
		}

		text = rest
	}

	ver.Pre = pre[:count]

	return ver, Valid
}

// parseIdentifier is semver.NewPRVersion.
func parseIdentifier(id string) (semver.PRVersion, bool) {
	if id == "" {
		return semver.PRVersion{}, false
	}

	numeric := true

	for i := range len(id) {
		c := id[i]

		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '-':
			numeric = false
		default:
			return semver.PRVersion{}, false
		}
	}

	if !numeric {
		return semver.PRVersion{VersionStr: id}, true
	}

	num, ok := parseVersionNumber(id)
	if !ok {
		return semver.PRVersion{}, false
	}

	return semver.PRVersion{VersionNum: num, IsNum: true}, true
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
