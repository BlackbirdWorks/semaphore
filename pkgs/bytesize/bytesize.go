package bytesize

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"unicode"
)

// Multipliers of the units. The units with the letter i are powers of 1024, the others powers of 1000.
const (
	kibi uint64 = 1 << (10 * (iota + 1))
	mebi
	gibi
	tebi
	pebi
	exbi
)

const (
	kilo uint64 = 1000
	mega        = kilo * kilo
	giga        = mega * kilo
	tera        = giga * kilo
	peta        = tera * kilo
	exa         = peta * kilo
)

// ErrInvalid is wrapped by the errors of [Parse].
var ErrInvalid = errors.New("invalid size")

// multiplier gives the number of bytes of a unit, written in lower case without spaces: "b", "kib", "kb", "k", and
// so on up to the exa units. The empty unit is the byte.
func multiplier(unit string) (uint64, bool) {
	switch unit {
	case "", "b":
		return 1, true
	case "ki", "kib":
		return kibi, true
	case "k", "kb":
		return kilo, true
	case "mi", "mib":
		return mebi, true
	case "m", "mb":
		return mega, true
	case "gi", "gib":
		return gibi, true
	case "g", "gb":
		return giga, true
	case "ti", "tib":
		return tebi, true
	case "t", "tb":
		return tera, true
	case "pi", "pib":
		return pebi, true
	case "p", "pb":
		return peta, true
	case "ei", "eib":
		return exbi, true
	case "e", "eb":
		return exa, true
	}

	return 0, false
}

// Parse reads a number, with a fraction or commas that group the digits, followed by an optional unit: b, k, m, g,
// t, p or e, each with an optional i (powers of 1024) and an optional b, in any case and after optional spaces. A
// unit without the letter i counts powers of 1000: "1KB" is 1000 bytes, "1KiB" is 1024. A number without a unit is a
// number of bytes. A fraction is cut to whole bytes.
func Parse(s string) (uint64, error) {
	lastDigit := 0
	hasComma := false

	for _, r := range s {
		if !unicode.IsDigit(r) && r != '.' && r != ',' {
			break
		}

		if r == ',' {
			hasComma = true
		}

		lastDigit++
	}

	num := s[:lastDigit]
	if hasComma {
		num = strings.ReplaceAll(num, ",", "")
	}

	f, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrInvalid, err)
	}

	unit := strings.ToLower(strings.TrimSpace(s[lastDigit:]))

	mult, ok := multiplier(unit)
	if !ok {
		return 0, fmt.Errorf("%w: unhandled size name %q", ErrInvalid, unit)
	}

	// A whole number is multiplied in integers: a float64 holds no integer above 2^53.
	if !strings.ContainsRune(num, '.') {
		if v, perr := strconv.ParseUint(num, 10, 64); perr == nil {
			hi, lo := bits.Mul64(v, mult)
			if hi == 0 {
				return lo, nil
			}

			return 0, fmt.Errorf("%w: too large: %v", ErrInvalid, s)
		}
	}

	f *= float64(mult)
	if f >= math.MaxUint64 {
		return 0, fmt.Errorf("%w: too large: %v", ErrInvalid, s)
	}

	return uint64(f), nil
}

// FormatIEC prints a number of bytes in the largest unit of 1024 powers (B, KiB, MiB, GiB, TiB, PiB, EiB) that keeps
// the integer part, rounded to two significant digits: 1536 is "1.5 KiB", 1048576 is "1.0 MiB", 15360 is "15 KiB".
// Below 10 bytes it prints the number of bytes ("9 B").
func FormatIEC(s uint64) string {
	const (
		base      = 1024
		minDigits = 2
	)

	if s < 10 {
		return fmt.Sprintf("%d B", s)
	}

	sizes := [...]string{"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	e := math.Floor(math.Log(float64(s)) / math.Log(base))
	val := float64(s) / math.Pow(base, e)

	// The number of decimals comes from the unrounded value, and the value is rounded once to it: rounding twice
	// flips the result at a boundary.
	intDigits := countDigits(int64(val))
	digits := max(minDigits-intDigits, 0)
	rounding := math.Pow10(digits)
	val = math.Floor(val*rounding+0.5) / rounding

	// Rounding may have carried into one more integer digit (9.996 gives 10.0): one decimal fewer then.
	if newIntDigits := countDigits(int64(val)); newIntDigits > intDigits {
		digits = max(digits-(newIntDigits-intDigits), 0)
	}

	return fmt.Sprintf("%.*f %s", digits, val, sizes[int(e)])
}

func countDigits(n int64) int {
	digits := 0

	for n != 0 {
		n /= 10
		digits++
	}

	return digits
}
