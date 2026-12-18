package bytesize_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/bytesize"
)

func TestParse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want uint64
	}{
		{name: "bytes", in: "42", want: 42},
		{name: "b", in: "42b", want: 42},
		{name: "upper case b", in: "42 B", want: 42},
		{name: "kib", in: "64KiB", want: 64 << 10},
		{name: "ki", in: "64 ki", want: 64 << 10},
		{name: "kb counts thousands", in: "64KB", want: 64000},
		{name: "k counts thousands", in: "2k", want: 2000},
		{name: "mib", in: "1MiB", want: 1 << 20},
		{name: "mb", in: "3mb", want: 3_000_000},
		{name: "gib", in: "1GiB", want: 1 << 30},
		{name: "tib", in: "1TiB", want: 1 << 40},
		{name: "tb", in: "1tb", want: 1_000_000_000_000},
		{name: "pib", in: "1pib", want: 1 << 50},
		{name: "pb", in: "1PB", want: 1_000_000_000_000_000},
		{name: "eib", in: "1EiB", want: 1 << 60},
		{name: "eb", in: "1e", want: 1_000_000_000_000_000_000},
		{name: "fraction", in: "1.5MiB", want: 3 << 19},
		{name: "fraction of a byte is cut", in: "1.9", want: 1},
		{name: "commas group digits", in: "1,024", want: 1024},
		{name: "spaces before the unit", in: "1  KiB", want: 1024},
		{name: "whole number above 2^53 is exact", in: "18446744073709551615", want: math.MaxUint64},
		{name: "zero", in: "0", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := bytesize.Parse(tt.in)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "no number", in: "MiB"},
		{name: "unknown unit", in: "1xb"},
		{name: "two units", in: "1kk"},
		{name: "double dot", in: "1.2.3"},
		{name: "whole number too large", in: "18446744073709551616"},
		{name: "whole number times the unit too large", in: "18446744073709551615k"},
		{name: "fraction too large", in: "18446744073709551616.5"},
		{name: "fraction times the unit too large", in: "17000000000.5eb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bytesize.Parse(tt.in)
			require.ErrorIs(t, err, bytesize.ErrInvalid)
		})
	}
}

func TestFormatIEC(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want string
		in   uint64
	}{
		{in: 0, want: "0 B"},
		{in: 9, want: "9 B"},
		{in: 10, want: "10 B"},
		{in: 1023, want: "1023 B"},
		{in: 1024, want: "1.0 KiB"},
		{in: 1536, want: "1.5 KiB"},
		{in: 15360, want: "15 KiB"},
		{in: 10230, want: "10 KiB"},
		{in: 1048575, want: "1024 KiB"},
		{in: 1 << 20, want: "1.0 MiB"},
		{in: 5 << 20, want: "5.0 MiB"},
		{in: 100 << 20, want: "100 MiB"},
		{in: 1 << 30, want: "1.0 GiB"},
		{in: 1 << 40, want: "1.0 TiB"},
		{in: 1 << 50, want: "1.0 PiB"},
		{in: 1 << 60, want: "1.0 EiB"},
		{in: math.MaxUint64, want: "16 EiB"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, bytesize.FormatIEC(tt.in))
		})
	}
}
