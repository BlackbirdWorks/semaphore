package evalcore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const numberType = "(number)"

func Test_JSONTypeExtractor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    any
		expected string
	}{
		{"string", "hello", "(string)"},
		{"integer", 42, numberType},
		{"float", 3.14, numberType},
		{"int8", int8(1), numberType},
		{"int16", int16(1), numberType},
		{"int32", int32(1), numberType},
		{"int64 (a TOML integer)", int64(1), numberType},
		{"uint", uint(1), numberType},
		{"uint8", uint8(1), numberType},
		{"uint16", uint16(1), numberType},
		{"uint32", uint32(1), numberType},
		{"uint64", uint64(1), numberType},
		{"float32", float32(1.5), numberType},
		{"bool", true, "(bool)"},
		{"[]interface", []any{1, "two", 3.0}, "([]interface{})"},
		{"map", map[string]any{"key1": "value1", "key2": 2}, "(map[string]interface{})"},
		{"map with keys of any kind (a YAML object with a key that is no string)", map[any]any{1: "one"},
			"(map[string]interface{})"},
		{fixtures.NullLiteral, nil, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.expected, evalcore.JSONTypeExtractor(tt.input))
		})
	}
}
