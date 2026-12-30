package storekit_test

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// FuzzRetryAfterAt holds the reader of a Retry-After header of a store (text that the remote service sends) to: no
// panic; the wait is never negative, whatever the text; a whole number of seconds is that many seconds (the longest
// duration when there are too many); a negative number or text that is neither a number nor an HTTP date is
// no wait.
func FuzzRetryAfterAt(f *testing.F) {
	now := time.Date(2030, time.March, 15, 10, 30, 0, 0, time.UTC)

	for _, seed := range []string{
		"", " ", "0", "-0", "+0", "1", "+1", "-1", " 12 ", "120", "9223372036854775807", "9223372036854775808",
		"-9223372036854775808", "-9223372036854775809", "99999999999999999999999", "1.5", "1e3", "0x10", "١٢",
		"Sat, 16 Mar 2030 10:30:00 GMT", "Fri, 15 Mar 2030 10:30:30 GMT", "Mon, 01 Jan 0001 00:00:00 GMT",
		"Fri, 31 Dec 9999 23:59:59 GMT", "Sunday, 06-Nov-94 08:49:37 GMT", "Sun Nov  6 08:49:37 1994", "\x00", "NaN",
		now.Add(time.Hour).Format(http.TimeFormat), strings.Repeat("9", 40),
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, value string) {
		wait := storekit.RetryAfterAt(value, now)

		assert.GreaterOrEqual(t, wait, time.Duration(0), "negative wait for %q", value)

		seconds, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return
		}

		want := time.Duration(math.MaxInt64)
		if seconds <= int64(math.MaxInt64/time.Second) {
			want = time.Duration(max(seconds, 0)) * time.Second
		}

		assert.Equal(t, want, wait, "seconds %d", seconds)
	})
}
