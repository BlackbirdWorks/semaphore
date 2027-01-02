package datestamp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/datestamp"
)

func date(year, nanos int) time.Time {
	return time.Date(year, time.January, 1, 0, 0, 0, nanos, time.UTC)
}

func TestOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		date time.Time
		name string
		want string
	}{
		{name: "the epoch", date: time.Unix(0, 0), want: "0"},
		{name: "nanoseconds in base 36", date: time.Unix(0, 36), want: "10"},
		{
			name: "a date that 64 bits of nanoseconds do not hold",
			date: time.Unix(36*36*36*36*36*36*36, 36), want: "~10000000.10",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, datestamp.Of(tt.date))
		})
	}
}

func TestAfter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		a, b string
		want bool
	}{
		{name: "a later date", a: datestamp.Of(date(2026, 1)), b: datestamp.Of(date(2026, 0)), want: true},
		{name: "an earlier date", a: datestamp.Of(date(2026, 0)), b: datestamp.Of(date(2026, 1))},
		{name: "the same date", a: datestamp.Of(date(2026, 0)), b: datestamp.Of(date(2026, 0))},
		{
			name: "a far date after a near one",
			a:    datestamp.Of(date(9999, 0)), b: datestamp.Of(date(2026, 0)), want: true,
		},
		{name: "a far past date before a near one", a: datestamp.Of(date(1, 0)), b: datestamp.Of(date(2026, 0))},
		{name: "a date after no stamp", a: datestamp.Of(date(1, 0)), want: true},
		{name: "no stamp before a date", b: datestamp.Of(date(1, 0))},
		{name: "a text that is no stamp is no date", a: "0", b: "not a stamp", want: true},
		{name: "two texts that are no stamps", a: "~x", b: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, datestamp.After(tt.a, tt.b))
		})
	}
}
