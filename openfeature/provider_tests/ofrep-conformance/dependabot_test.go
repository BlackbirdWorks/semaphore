package ofrepconformance_test

import (
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// matrixPackages are the packages the table of the client compatibility page reads (see ofrepRows and goffRows in
// docs_test.go), per Dependabot ecosystem and directory.
func matrixPackages() map[string]map[string][]string {
	const (
		providerTests = "/openfeature/provider_tests/"
		nugetSDK      = "OpenFeature"
	)

	return map[string]map[string][]string{
		"gomod": {
			providerTests + "go-integration-tests": {
				"github.com/open-feature/go-sdk",
				"github.com/open-feature/go-sdk-contrib/providers/ofrep",
				"github.com/open-feature/go-sdk-contrib/providers/go-feature-flag",
			},
		},
		"npm": {
			providerTests + "ofrep-js-server": {"@openfeature/server-sdk", "@openfeature/ofrep-provider"},
			providerTests + "ofrep-js-web":    {"@openfeature/web-sdk", "@openfeature/ofrep-web-provider"},
			providerTests + "js-integration-tests": {
				"@openfeature/server-sdk",
				"@openfeature/go-feature-flag-provider",
			},
			providerTests + "js-web-integration-tests": {
				"@openfeature/web-sdk",
				"@openfeature/go-feature-flag-web-provider",
			},
		},
		"maven": {
			providerTests + "java-integration-tests": {
				"dev.openfeature:sdk",
				"dev.openfeature.contrib.providers:go-feature-flag",
			},
			providerTests + "ofrep-java-tests": {"dev.openfeature:sdk", "dev.openfeature.contrib.providers:ofrep"},
		},
		"nuget": {
			providerTests + "dotnet-integration-tests/ProviderTests": {
				nugetSDK,
				"OpenFeature.Contrib.GOFeatureFlag",
			},
			providerTests + "dotnet-integration-tests/ExtrasTests": {
				nugetSDK,
				"OpenFeature.Providers.GOFeatureFlag",
			},
			providerTests + "ofrep-dotnet-tests": {nugetSDK, "OpenFeature.Providers.Ofrep"},
		},
		"pip": {
			providerTests + "ofrep-python": {"openfeature-sdk", "openfeature-provider-ofrep"},
		},
	}
}

// ignoredIn returns the dependency names an update entry of the Dependabot file ignores, when the entry covers the
// ecosystem and the directory.
func ignoredIn(entry map[string]any, ecosystem, dir string) []string {
	if entry["package-ecosystem"] != ecosystem {
		return nil
	}

	//nolint:errcheck // optional type assertion; zero value fails assertion
	dirs, _ := entry["directories"].([]any)
	dirs = append(dirs, entry["directory"])

	if !containsAny(dirs, dir) {
		return nil
	}

	var names []string

	//nolint:errcheck // optional type assertion; zero value fails assertion
	rules, _ := entry["ignore"].([]any)
	for _, rule := range rules {
		if fields, ok := rule.(map[string]any); ok {
			if name, isString := fields["dependency-name"].(string); isString {
				names = append(names, name)
			}
		}
	}

	return names
}

func containsAny(values []any, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}

	return false
}

// ignoredByAny reports whether an update entry of the ecosystem and the directory ignores the package.
func ignoredByAny(updates []map[string]any, ecosystem, dir, pkg string) bool {
	for _, entry := range updates {
		for _, name := range ignoredIn(entry, ecosystem, dir) {
			//nolint:errcheck // pattern is validated fixture syntax
			if ok, _ := path.Match(name, pkg); ok {
				return true
			}
		}
	}

	return false
}

// A version of a package of the compatibility table is a statement of what was tested: a bot must not move it.
func TestDependabotLeavesTheCompatibilityMatrixAlone(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", ".github", "dependabot.yml"))
	require.NoError(t, err)

	var config struct {
		Updates []map[string]any `yaml:"updates"`
	}

	require.NoError(t, yaml.Unmarshal(raw, &config))

	for ecosystem, dirs := range matrixPackages() {
		for dir, packages := range dirs {
			for _, pkg := range packages {
				covered := ignoredByAny(config.Updates, ecosystem, dir, pkg)

				assert.True(t, covered, "%s %s: %s feeds the compatibility table and must be ignored by Dependabot",
					ecosystem, dir, pkg)
			}
		}
	}
}
