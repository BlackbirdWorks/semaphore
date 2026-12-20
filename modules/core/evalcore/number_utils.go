package evalcore

import (
	"math"
)

// IsIntegral returns true if the float is a whole number that an int holds: the comparison is made in float space,
// against the exact bounds of int (minus 2^63 up to, not including, 2^63 on a 64-bit platform), so that no platform
// converts a value out of range (the Go spec leaves the result of that conversion open: amd64 and arm64 differ). NaN
// and the infinities are not integral.
func IsIntegral(val float64) bool {
	return val >= float64(math.MinInt) && val < -float64(math.MinInt) && val == math.Trunc(val)
}

// AsInt is value as an int, when an int holds it and value is a number of any integer or float type. A float loses its
// fraction (3.7 is 3, as GO Feature Flag reads a float variation asked as an int), but it is converted only when it is
// finite and inside the bounds of an int, compared in float space: NaN, the infinities and a value out of range, 1e30
// for one, are not converted (the Go spec leaves that conversion open, so the result would differ by platform). So is
// an unsigned or 64 bit integer that an int does not hold.
func AsInt(value any) (int, bool) {
	switch number := value.(type) {
	case int:
		return number, true
	case float64:
		return floatToInt(number)
	case float32:
		return floatToInt(float64(number))
	case int64:
		if number < math.MinInt || number > math.MaxInt {
			return 0, false
		}

		return int(number), true
	case uint:
		return fitsInt(uint64(number))
	case uint64:
		return fitsInt(number)
	case uint32:
		return fitsInt(uint64(number))
	}

	return smallToInt(value)
}

// smallToInt is value as an int, when it is an integer type that an int always holds.
func smallToInt(value any) (int, bool) {
	switch number := value.(type) {
	case int32:
		return int(number), true
	case int16:
		return int(number), true
	case int8:
		return int(number), true
	case uint16:
		return int(number), true
	case uint8:
		return int(number), true
	}

	return 0, false
}

// floatToInt is the number without its fraction, when it is finite and an int holds it.
func floatToInt(number float64) (int, bool) {
	if math.IsNaN(number) || number < float64(math.MinInt) || number >= -float64(math.MinInt) {
		return 0, false
	}

	return int(number), true
}

// AsFloat is value as a float64, when value is a number of any integer or float type. An integer above 2^53 loses
// precision in it, without an error (GO Feature Flag does not convert an integer to a float at all, so it has no rule
// to follow: this one is the Go conversion).
func AsFloat(value any) (float64, bool) {
	switch number := value.(type) {
	case float64:
		return number, true
	case int:
		return float64(number), true
	case int64:
		return float64(number), true
	case int32:
		return float64(number), true
	case int16:
		return float64(number), true
	case int8:
		return float64(number), true
	case uint:
		return float64(number), true
	case uint64:
		return float64(number), true
	case uint32:
		return float64(number), true
	case uint16:
		return float64(number), true
	case uint8:
		return float64(number), true
	case float32:
		return float64(number), true
	}

	return 0, false
}

// fitsInt is number as an int, when an int holds it.
func fitsInt(number uint64) (int, bool) {
	if number > math.MaxInt {
		return 0, false
	}

	return int(number), true
}
