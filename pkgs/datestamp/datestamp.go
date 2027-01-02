// Package datestamp writes a date as a short text and tells which of two such texts names the later date.
//
// A stamp is a count of nanoseconds since the epoch in base 36 or, for a date outside what 64 bits of nanoseconds hold,
// "~" seconds "." nanoseconds.
package datestamp

import (
	"strconv"
	"strings"
	"time"
)

// base is the base of the numbers of a stamp.
const base = 36

// extreme marks a stamp that is written as seconds and nanoseconds; a count of nanoseconds never has it.
const extreme = "~"

// Of is the stamp of a date. The nanoseconds since the epoch do not fit 64 bits for a year before 1678 or after 2262 (a
// flag file may write 0001-01-01 or 9999-12-31), and a wrapped count would give two dates 584 years apart the same
// text: such a date is its seconds and nanoseconds.
func Of(date time.Time) string {
	if date.Equal(time.Unix(0, date.UnixNano())) {
		return strconv.FormatInt(date.UnixNano(), base)
	}

	seconds := strconv.FormatInt(date.Unix(), base)

	return extreme + seconds + "." + strconv.FormatInt(int64(date.Nanosecond()), base)
}

// After reports whether the date of the stamp a is after the one of b. No stamp (the empty text, or one that is no
// stamp) is before every date.
func After(a, b string) bool {
	if a == b {
		return false
	}

	dateA, okA := parse(a)
	dateB, okB := parse(b)

	if okA != okB {
		return okA // a stamp is after no stamp
	}

	return dateA.After(dateB)
}

// parse is the date of a stamp, false for no stamp (or one that is no stamp).
func parse(stamp string) (time.Time, bool) {
	if stamp == "" {
		return time.Time{}, false // without the error value that parsing it would build
	}

	text, isExtreme := strings.CutPrefix(stamp, extreme)
	secText, nanoText, _ := strings.Cut(text, ".")

	if !isExtreme {
		secText, nanoText = "0", text // a count of nanoseconds
	}

	seconds, errSec := strconv.ParseInt(secText, base, 64)
	nanos, errNano := strconv.ParseInt(nanoText, base, 64)

	if errSec != nil || errNano != nil {
		return time.Time{}, false
	}

	return time.Unix(seconds, nanos).UTC(), true
}
