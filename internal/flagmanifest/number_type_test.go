package flagmanifest_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagmanifest"
	"github.com/blackbirdworks/semaphore/internal/flagmanifest/model"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestFlagTypeFromVariations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		variations map[string]*any
		expected   model.FlagType
		expectErr  bool
	}{
		{
			name: "single boolean type",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any(true)

					return &v
				}(),
			},
			expected:  model.FlagTypeBoolean,
			expectErr: false,
		},
		{
			name: "single string type",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any("test")

					return &v
				}(),
			},
			expected:  model.FlagTypeString,
			expectErr: false,
		},
		{
			name: "single integer type",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any(42)

					return &v
				}(),
			},
			expected:  model.FlagTypeInteger,
			expectErr: false,
		},
		{
			name: "single int64 type (a TOML integer)",
			variations: map[string]*any{
				fixtures.VarOne: new(any(int64(42))),
			},
			expected:  model.FlagTypeInteger,
			expectErr: false,
		},
		{
			name: "single float type",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any(42.0)

					return &v
				}(),
			},
			expected:  model.FlagTypeFloat,
			expectErr: false,
		},
		{
			name: "single object type",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any(map[string]any{"key": "value"})

					return &v
				}(),
			},
			expected:  model.FlagTypeObject,
			expectErr: false,
		},
		{
			name: "ignore nil values type",
			variations: map[string]*any{
				fixtures.VarOne: nil,
				fixtures.VarTwo: new(any(map[string]any{"toto": "titi"})),
			},
			expected:  model.FlagTypeObject,
			expectErr: false,
		},
		{
			name: "mixed integer and float (with .0) types",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any(42)

					return &v
				}(),
				fixtures.VarTwo: func() *any {
					v := any(42.0)

					return &v
				}(),
			},
			expected:  model.FlagTypeInteger,
			expectErr: false,
		},
		{
			name: "mixed integer and float types",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any(42)

					return &v
				}(),
				fixtures.VarTwo: func() *any {
					v := any(42.2)

					return &v
				}(),
			},
			expected:  model.FlagTypeFloat,
			expectErr: false,
		},
		{
			name: "unknown type",
			variations: map[string]*any{
				fixtures.VarOne: func() *any {
					v := any([]int{1, 2, 3})

					return &v
				}(),
			},
			expected:  "",
			expectErr: true,
		},
		{
			name:       "nil variations",
			variations: nil,
			expected:   "",
			expectErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result, err := flagmanifest.FlagTypeFromVariations(tt.variations)
			if tt.expectErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, result)
			}
		})
	}
}
