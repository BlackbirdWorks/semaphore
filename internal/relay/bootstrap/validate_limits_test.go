package bootstrap_test

import (
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

const ruleMax = "max"

// ruleOf returns the parameter of the rule key in the validate tag of the field, and whether the tag has it.
func ruleOf(field *reflect.StructField, key string) (string, bool) {
	for rule := range strings.SplitSeq(field.Tag.Get(validate.TagName), ",") {
		if name, value, found := strings.Cut(rule, "="); found && name == key {
			return value, true
		}
	}

	return "", false
}

// A limit written in a tag (max=10m) is the constant that the code states: the two cannot drift apart.
func TestValidateTags_LimitsAreTheConstants(t *testing.T) {
	t.Parallel()

	tests := []struct {
		typ          reflect.Type
		field        string
		wantDuration time.Duration
		wantNumber   int64
	}{
		{typ: reflect.TypeFor[bootstrap.Exporter](), field: "BlockTimeout", wantDuration: bootstrap.MaxBlockTimeout},
		{
			typ:          reflect.TypeFor[bootstrap.Exporter](),
			field:        "DrainTimeout",
			wantDuration: bootstrap.MaxShutdownDuration,
		},
		{typ: reflect.TypeFor[bootstrap.Exporter](), field: "MaxBytes", wantNumber: bootstrap.MaxBatchBytes},
		{
			typ:          reflect.TypeFor[bootstrap.ExporterRetry](),
			field:        "InitialBackoff",
			wantDuration: bootstrap.MaxRetryBackoff,
		},
		{typ: reflect.TypeFor[bootstrap.ExporterRetry](), field: "MaxBackoff", wantDuration: bootstrap.MaxRetryBackoff},
		{typ: reflect.TypeFor[bootstrap.ExporterRetry](), field: "MaxElapsed", wantDuration: bootstrap.MaxRetryElapsed},
		{typ: reflect.TypeFor[bootstrap.HTTPTimeouts](), field: "Connect", wantDuration: storekit.MaxHTTPTimeout},
		{
			typ:          reflect.TypeFor[bootstrap.HTTPTimeouts](),
			field:        "ResponseHeader",
			wantDuration: storekit.MaxHTTPTimeout,
		},
		{typ: reflect.TypeFor[bootstrap.HTTPTimeouts](), field: "Request", wantDuration: storekit.MaxHTTPTimeout},
		{
			typ:          reflect.TypeFor[bootstrap.CloudTimeouts](),
			field:        "Request",
			wantDuration: storekit.MaxCloudRequestTimeout,
		},
		{
			typ:        reflect.TypeFor[bootstrap.HTTPConnection](),
			field:      "MaxRedirects",
			wantNumber: storekit.MaxHTTPRedirects,
		},
	}

	for _, tt := range tests {
		t.Run(tt.typ.Name()+"."+tt.field, func(t *testing.T) {
			t.Parallel()

			field, found := tt.typ.FieldByName(tt.field)
			require.True(t, found)

			text, found := ruleOf(&field, ruleMax)
			require.True(t, found, "the field has no max")

			if tt.wantDuration != 0 {
				got, err := time.ParseDuration(text)
				require.NoError(t, err)
				assert.Equal(t, tt.wantDuration, got)

				return
			}

			got, err := strconv.ParseInt(text, 10, 64)
			require.NoError(t, err)
			assert.Equal(t, tt.wantNumber, got)
		})
	}
}

// ruleNames collects the names of the rules written in the validate tags of typ and the structs below it, without their
// parameters.
func ruleNames(typ reflect.Type, seen map[reflect.Type]bool, names map[string]bool) {
	if seen[typ] {
		return
	}

	seen[typ] = true

	for field := range typ.Fields() {
		for rule := range strings.SplitSeq(field.Tag.Get(validate.TagName), ",") {
			if name, _, _ := strings.Cut(rule, "="); name != "" {
				names[name] = true
			}
		}

		if child, isStruct := elemStruct(field.Type); isStruct && child.PkgPath() == typ.PkgPath() {
			ruleNames(child, seen, names)
		}
	}
}

// The names that the linter accepts in a validate tag (.golangci.yml) are the custom names that the tags of the
// bootstrap types use and the rules of pkgs/validate: a name that a tag uses and the list lacks fails the linter, and
// a name in the list that nothing registers or uses is stale.
func TestValidateTags_LinterListIsComplete(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.golangci.yml")
	require.NoError(t, err)

	var config struct {
		Linters struct {
			Settings struct {
				Revive struct {
					Rules []struct {
						Name      string   `yaml:"name"`
						Arguments []string `yaml:"arguments"`
					} `yaml:"rules"`
				} `yaml:"revive"`
			} `yaml:"settings"`
		} `yaml:"linters"`
	}

	require.NoError(t, yaml.Unmarshal(raw, &config))

	var listed []string

	for _, rule := range config.Linters.Settings.Revive.Rules {
		for _, argument := range rule.Arguments {
			if key, options, _ := strings.Cut(argument, ","); rule.Name == "struct-tag" && key == validate.TagName {
				listed = strings.Split(options, ",")
			}
		}
	}

	require.NotEmpty(t, listed)

	used := map[string]bool{}
	for _, root := range taggedRoots() {
		ruleNames(root, map[reflect.Type]bool{}, used)
	}

	// the rules of the library itself need no entry
	library := []string{"required", "required_if", "omitempty", "dive", "min", ruleMax, "oneof", "excludes"}

	for name := range used {
		if !slices.Contains(library, name) {
			assert.Contains(t, listed, name, "a tag uses a rule that the linter list lacks")
		}
	}

	known := append(validate.Tags(), "-")
	for _, name := range listed {
		assert.True(t, used[name] || slices.Contains(known, name), "the list has %q, which nothing uses", name)
	}
}
