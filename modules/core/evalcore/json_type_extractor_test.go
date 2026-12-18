package evalcore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func Test_JSONTypeExtractor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    any
		expected string
	}{
		{"string", "hello", "(string)"},
		{"integer", 42, "(number)"},
		{"float", 3.14, "(number)"},
		{"int8", int8(1), "(number)"},
		{"int16", int16(1), "(number)"},
		{"int32", int32(1), "(number)"},
		{"int64 (a TOML integer)", int64(1), "(number)"},
		{"uint", uint(1), "(number)"},
		{"uint8", uint8(1), "(number)"},
		{"uint16", uint16(1), "(number)"},
		{"uint32", uint32(1), "(number)"},
		{"uint64", uint64(1), "(number)"},
		{"float32", float32(1.5), "(number)"},
		{"bool", true, "(bool)"},
		{"[]interface", []any{1, "two", 3.0}, "([]interface{})"},
		{"map", map[string]any{"key1": "value1", "key2": 2}, "(map[string]interface{})"},
		{fixtures.NullLiteral, nil, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.expected, evalcore.JSONTypeExtractor(tt.input))
		})
	}
}
