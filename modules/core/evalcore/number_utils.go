package evalcore

// IsIntegral returns true if the float is an integer.
func IsIntegral(val float64) bool {
	return val == float64(int64(val))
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
		return int(number), true
	case uint64:
		return int(number), true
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
