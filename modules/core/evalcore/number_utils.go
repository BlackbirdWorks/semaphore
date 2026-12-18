package evalcore

import "math"

// IsIntegral returns true if the float is a whole number that an int holds: the comparison is made in float space,
// against the exact bounds of int (minus 2^63 up to, not including, 2^63 on a 64-bit platform), so that no platform
// converts a value out of range (the Go spec leaves the result of that conversion open: amd64 and arm64 differ). NaN
// and the infinities are not integral.
func IsIntegral(val float64) bool {
	return val >= float64(math.MinInt) && val < -float64(math.MinInt) && val == math.Trunc(val)
}

// AsInt is value as an int, when value is a number of any integer or float type (a float loses its fraction).
func AsInt(value any) (int, bool) {
	switch number := value.(type) {
	case int:
		return number, true
	case float64:
		return int(number), true
	case int64:
		return int(number), true
	case int32:
		return int(number), true
	case int16:
		return int(number), true
	case int8:
		return int(number), true
	case uint:
		return fitsInt(uint64(number))
	case uint64:
		return fitsInt(number)
	case uint32:
		return int(number), true
	case uint16:
		return int(number), true
	case uint8:
		return int(number), true
	case float32:
		return int(number), true
	}

	return 0, false
}

// AsFloat is value as a float64, when value is a number of any integer or float type.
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
