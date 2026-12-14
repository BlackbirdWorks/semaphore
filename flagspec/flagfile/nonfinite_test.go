package flagfile_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
)

const (
	fileYAML = "yaml"
	fileTOML = "toml"
	fileJSON = "json"
)

// A number that JSON cannot carry (NaN, infinity) in a flag file would make every answer that holds the flag fail to
// encode: the bulk evaluation, all flags and the configuration endpoint answer 500 for every flag of the set. The
// flag is refused at load, by its key, and the other flags of the file stay.
func TestValidateFlags_NonFiniteNumber(t *testing.T) {
	t.Parallel()

	yamlFlag := func(variations, extra string) string {
		return "good:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n" +
			"bad:\n  variations:\n" + variations + "  defaultRule:\n    variation: a\n" + extra
	}
	tomlFlag := func(variations, extra string) string {
		return "[good.variations]\na = 1\n[good.defaultRule]\nvariation = \"a\"\n" +
			"[bad.variations]\n" + variations + "[bad.defaultRule]\nvariation = \"a\"\n" + extra
	}

	tests := []struct {
		name   string
		format string
		file   string
	}{
		{"yaml .nan variation", fileYAML, yamlFlag("    a: .nan\n", "")},
		{"yaml .inf variation", fileYAML, yamlFlag("    a: .inf\n", "")},
		{"yaml -.inf variation", fileYAML, yamlFlag("    a: -.inf\n", "")},
		{"yaml .Inf variation", fileYAML, yamlFlag("    a: .Inf\n", "")},
		{"yaml nested variation value", fileYAML, yamlFlag("    a: {x: [1, .nan]}\n", "")},
		{"yaml metadata", fileYAML, yamlFlag("    a: 1\n", "  metadata:\n    m: .inf\n")},
		{"yaml nested metadata", fileYAML, yamlFlag("    a: 1\n", "  metadata:\n    m: {n: [-.inf]}\n")},
		{"toml nan variation", fileTOML, tomlFlag("a = nan\n", "")},
		{"toml inf variation", fileTOML, tomlFlag("a = inf\n", "")},
		{"toml -inf variation", fileTOML, tomlFlag("a = -inf\n", "")},
		{"toml +nan variation", fileTOML, tomlFlag("a = +nan\n", "")},
		{"toml nested variation value", fileTOML, tomlFlag("a = {x = [1.0, nan]}\n", "")},
		{"toml metadata", fileTOML, tomlFlag("a = 1\n", "[bad.metadata]\nm = inf\n")},
		{"toml disabled rule percentage", fileTOML, tomlFlag("a = 1\nb = 2\n",
			"[[bad.targeting]]\nname = \"r\"\nquery = 'key eq \"x\"'\ndisable = true\n"+
				"[bad.targeting.percentage]\na = nan\nb = 100.0\n")},
		{"toml default rule percentage", fileTOML, tomlFlag("a = 1\nb = 2\n",
			"[bad.defaultRule.percentage]\na = inf\nb = 100.0\n")},
		{"toml progressive rollout percentage", fileTOML, tomlFlag("a = 1\nb = 2\n",
			"[bad.defaultRule.progressiveRollout.initial]\nvariation = \"a\"\npercentage = nan\n"+
				"date = 2030-01-01T00:00:00Z\n")},
		{"toml scheduled step variation", fileTOML, tomlFlag("a = 1\n",
			"[[bad.scheduledRollout]]\ndate = 2031-01-01T00:00:00Z\n[bad.scheduledRollout.variations]\nc = nan\n")},
		{"toml scheduled step metadata", fileTOML, tomlFlag("a = 1\n",
			"[[bad.scheduledRollout]]\ndate = 2031-01-01T00:00:00Z\n[bad.scheduledRollout.metadata]\nm = [inf]\n")},
		{"toml scheduled step default rule percentage", fileTOML, tomlFlag("a = 1\n",
			"[[bad.scheduledRollout]]\ndate = 2031-01-01T00:00:00Z\n"+
				"[bad.scheduledRollout.defaultRule.percentage]\na = nan\nb = 1.0\n")},
		{"toml scheduled step rule percentage", fileTOML, tomlFlag("a = 1\n",
			"[[bad.scheduledRollout]]\ndate = 2031-01-01T00:00:00Z\n[[bad.scheduledRollout.targeting]]\nname = \"r\"\n"+
				"query = 'key eq \"x\"'\n[bad.scheduledRollout.targeting.percentage]\na = nan\nb = 1.0\n")},
		{"yaml scheduled step variation", fileYAML, yamlFlag("    a: 1\n",
			"  scheduledRollout:\n    - date: 2031-01-01T00:00:00Z\n      variations:\n        c: .nan\n")},
		{"json 1e999 variation", fileJSON, `{"good":{"variations":{"a":1},"defaultRule":{"variation":"a"}},` +
			`"bad":{"variations":{"a":1e999},"defaultRule":{"variation":"a"}}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := flagfile.ParseConfig([]byte(tt.file), tt.format)
			if tt.format == fileJSON {
				// the JSON reader refuses the number itself
				require.Error(t, err)

				return
			}

			require.NoError(t, err)

			errs := flagfile.ValidateFlags(flags)
			require.Len(t, errs, 1, "exactly the flag with the number is refused")
			assert.Equal(t, "bad", errs[0].Flag)
			assert.ErrorContains(t, errs[0], "NaN or infinity")
		})
	}
}
