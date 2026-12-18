package evalcore

// JSONTypeExtractor returns the JSON type name of the variation value.
func JSONTypeExtractor(variation any) string {
	switch variation.(type) {
	case string:
		return "(string)"
	case float64, float32, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "(number)"
	case bool:
		return "(bool)"
	case []any:
		return "([]interface{})"
	case map[string]any:
		return "(map[string]interface{})"
	}

	return ""
}
