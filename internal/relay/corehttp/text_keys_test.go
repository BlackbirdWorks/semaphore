package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The spellings of the keys and the names that the tests below use.
const (
	tkTrue       = "True"
	tkLowerTrue  = "true"
	tkUpperTrue  = "TRUE"
	tkFalse      = "False"
	tkYes        = "yes"
	tkInteger    = "1"
	tkFloat      = "1.0"
	tkHex        = "0x10"
	tkExp        = "1e3"
	tkDate       = "2026-01-01"
	tkQuoted     = `"True"`
	tkDefault    = "Default"
	tkNull       = "~"
	tkIntegerCase = "integer"
)

// evalAnswer is the part of an OFREP answer that these tests read.
type evalAnswer struct {
	Value   any    `json:"value"`
	Variant string `json:"variant"`
	Reason  string `json:"reason"`
}

// evalFlagFile serves one flag file from a flag set that has the tenant key, and returns the status and answer of an
// evaluation of the flag for the targeting key.
func evalFlagFile(t *testing.T, file, flag, targetingKey string) (int, evalAnswer) {
	t.Helper()

	rig := newV2With(t, &v2Options{cold: true})
	rig.sets = []flagspec.FlagSet{{Name: setName, Sources: []string{flagsB}, APIKeys: []string{tenantKey}}}
	rig.flags[flagsB] = []byte(file)
	rig.write(t)

	_, err := rig.core.Refresh(t.Context())
	require.NoError(t, err)

	code, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+flag,
		`{"context":{"targetingKey":"`+targetingKey+`"}}`, keyHeader(tenantKey))

	var answer evalAnswer
	if code == http.StatusOK {
		require.NoError(t, jsonv2.Unmarshal(body, &answer, jsonkit.Lenient()))
	}

	return code, answer
}

// The example flag file of the repository, which names its variations True and False (YAML booleans), is served:
// GO Feature Flag reads such a key by its text, and so does the relay.
func TestFlagSources_RepositoryExampleFile(t *testing.T) {
	t.Parallel()

	file, err := os.ReadFile("../../../testdata/flag-config.yaml")
	require.NoError(t, err)

	tests := []struct {
		name        string
		flag        string
		key         string
		wantVariant string
		wantReason  string
		wantValue   bool
	}{
		{"percentage 100 of True", "test-flag", "random-key", tkTrue, reasonTargetMatch, true},
		{"default rule", "test-flag", "other-key", tkDefault, reasonTargetMatch, false},
		{"second flag default", "test-flag2", "random-key", tkDefault, reasonTargetMatch, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, answer := evalFlagFile(t, string(file), tt.flag, tt.key)
			require.Equal(t, http.StatusOK, code)
			assert.Equal(t, tt.wantValue, answer.Value)
			assert.Equal(t, tt.wantVariant, answer.Variant)
			assert.Equal(t, tt.wantReason, answer.Reason)
		})
	}
}

// A variation, a percentage entry, a metadata key and the reference of a rule that are YAML booleans, numbers or dates
// are served under the name as written; a null key is still refused (the flag file is kept out, so the flag is gone).
func TestFlagSources_TextKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		key         string
		wantVariant string
		wantServed  bool
	}{
		{"True", tkTrue, tkTrue, true},
		{"true", tkLowerTrue, tkLowerTrue, true},
		{"TRUE", tkUpperTrue, tkUpperTrue, true},
		{"False", tkFalse, tkFalse, true},
		{"yes", tkYes, tkYes, true},
		{tkIntegerCase, tkInteger, tkInteger, true},
		{"float", tkFloat, tkFloat, true},
		{"hex", tkHex, tkHex, true},
		{"exponent", tkExp, tkExp, true},
		{"date", tkDate, tkDate, true},
		{"quoted", tkQuoted, tkTrue, true},
		{"null", tkNull, "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			file := "f:\n  variations:\n    " + tt.key + ": 5\n    other: 6\n  defaultRule:\n    percentage:\n      " + tt.key +
				": 100\n      other: 0\n  metadata:\n    " + tt.key + ": m\n"

			code, answer := evalFlagFile(t, file, "f", "user-1")
			if !tt.wantServed {
				assert.Equal(t, http.StatusUnauthorized, code)

				return
			}

			require.Equal(t, http.StatusOK, code)
			assert.InDelta(t, 5, answer.Value, 0)
			assert.Equal(t, tt.wantVariant, answer.Variant)
		})
	}
}
