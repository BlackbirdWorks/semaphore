package bytesize

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

const (
	// binaryBase and decimalBase are what a unit with the letter i and a unit without it count by.
	binaryBase  = 1024
	decimalBase = 1000
	// unitLetters are the letters of the units, from the kilo (power 1) to the exa (power 6).
	unitLetters = "kmgtpe"
	// smallest is the first number of bytes that is printed with a unit: below it the number is printed as it is.
	smallest = 10
	// half is added before the rounding down of a rounded value.
	half = 0.5
)

// ErrInvalid is wrapped by the errors of [Parse].
var ErrInvalid = errors.New("invalid size")

// multiplier gives the number of bytes of a unit, written in lower case without spaces: a letter of "kmgtpe" or none,
// then an optional i (powers of 1024), then an optional b ("b", "kib", "kb", "k", and so on up to the exa units). The
// empty unit and "b" are the byte.
func multiplier(unit string) (uint64, bool) {
	if unit == "" || unit == "b" {
		return 1, true
	}

	letter := strings.TrimSuffix(unit, "b")
	binary := strings.HasSuffix(letter, "i")
	letter = strings.TrimSuffix(letter, "i")

	if len(letter) != 1 {
		return 0, false
	}

	power := strings.IndexByte(unitLetters, letter[0]) + 1
	if power == 0 {
		return 0, false
	}

	base := uint64(decimalBase)
	if binary {
		base = binaryBase
	}

	mult := uint64(1)
	for range power {
		mult *= base
	}

	return mult, true
}

// numberEnd is the byte offset where the number of text ends (the digits, points and commas at its start), and whether
// the number has a comma. Only ASCII digits count, so that every character of the number is one byte.
func numberEnd(text string) (int, bool) {
	end, hasComma := 0, false

	for end < len(text) {
		char := text[end]
		if (char < '0' || char > '9') && char != '.' && char != ',' {
			break
		}

		hasComma = hasComma || char == ','
		end++
	}

	return end, hasComma
}

// Parse reads a number, with a fraction or commas that group the digits, followed by an optional unit: b, k, m, g,
// t, p or e, each with an optional i (powers of 1024) and an optional b, in any case and after optional spaces. A
// unit without the letter i counts powers of 1000: "1KB" is 1000 bytes, "1KiB" is 1024. A number without a unit is a
// number of bytes. A fraction is cut to whole bytes.
func Parse(text string) (uint64, error) {
	lastDigit, hasComma := numberEnd(text)

	num := text[:lastDigit]
	if hasComma {
		num = strings.ReplaceAll(num, ",", "")
	}

	fraction, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrInvalid, err)
	}

	unit := strings.ToLower(strings.TrimSpace(text[lastDigit:]))

	mult, ok := multiplier(unit)
	if !ok {
		return 0, fmt.Errorf("%w: unhandled size name %q", ErrInvalid, unit)
	}

	// A whole number is multiplied in integers: a float64 holds no integer above 2^53.
	if !strings.ContainsRune(num, '.') {
		whole, perr := strconv.ParseUint(num, 10, 64)
		if perr == nil {
			hi, lo := bits.Mul64(whole, mult)
			if hi == 0 {
				return lo, nil
			}

			return 0, fmt.Errorf("%w: too large: %v", ErrInvalid, text)
		}
	}

	fraction *= float64(mult)
	if fraction >= math.MaxUint64 {
		return 0, fmt.Errorf("%w: too large: %v", ErrInvalid, text)
	}

	return uint64(fraction), nil
}

// FormatIEC prints a number of bytes in the largest unit of 1024 powers (B, KiB, MiB, GiB, TiB, PiB, EiB) that keeps
// the integer part, rounded to two significant digits: 1536 is "1.5 KiB", 1048576 is "1.0 MiB", 15360 is "15 KiB".
// Below 10 bytes it prints the number of bytes ("9 B").
func FormatIEC(size uint64) string {
	const minDigits = 2

	if size < smallest {
		return fmt.Sprintf("%d B", size)
	}

	sizes := [...]string{"B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	exponent := math.Floor(math.Log(float64(size)) / math.Log(binaryBase))
	val := float64(size) / math.Pow(binaryBase, exponent)

	// The number of decimals comes from the unrounded value, and the value is rounded once to it: rounding twice
	// flips the result at a boundary.
	intDigits := countDigits(int64(val))
	digits := max(minDigits-intDigits, 0)
	rounding := math.Pow10(digits)
	val = math.Floor(val*rounding+half) / rounding

	// Rounding may have carried into one more integer digit (9.996 gives 10.0): one decimal fewer then.
	if newIntDigits := countDigits(int64(val)); newIntDigits > intDigits {
		digits = max(digits-(newIntDigits-intDigits), 0)
	}

	return fmt.Sprintf("%.*f %s", digits, val, sizes[int(exponent)])
}

func countDigits(n int64) int {
	digits := 0

	for n != 0 {
		n /= 10
		digits++
	}

	return digits
}
