package dto_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

func TestConvertToFlagStruct_TOMLDateFlag_ManyFlags(t *testing.T) {
	t.Parallel()

	buildDoc := func(count int) string {
		var doc strings.Builder

		for i := range count {
			name := "f" + string(rune('a'+i))
			_, _ = doc.WriteString("[" + name + "]\n")
			_, _ = doc.WriteString("variations = {a = 1}\n")
			_, _ = doc.WriteString("[" + name + ".defaultRule]\n")
			_, _ = doc.WriteString("variation = 'a'\n")
			_, _ = doc.WriteString("[[" + name + ".scheduledRollout]]\n")
			_, _ = doc.WriteString("date = \"bad-date\"\n")
		}

		return doc.String()
	}

	tests := []struct {
		name         string
		wantContains string
		wantExcludes string
		count        int
	}{
		{name: "single flag reports flag name", count: 1, wantContains: "bad-date"},
		{
			name:         "duplicate across many flags returns early without blaming first flag",
			count:        20,
			wantExcludes: "flag \"fa\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dto.ConvertToFlagStruct([]byte(buildDoc(tt.count)), "toml")
			require.Error(t, err)

			if tt.wantContains != "" {
				require.ErrorContains(t, err, tt.wantContains)
			}

			if tt.wantExcludes != "" {
				assert.NotContains(t, err.Error(), tt.wantExcludes)
			}
		})
	}
}
