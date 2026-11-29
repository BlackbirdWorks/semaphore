package ofrepconformance_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	tableStart = "<!-- compatibility-table:start -->"
	tableEnd   = "<!-- compatibility-table:end -->"
)

var (
	// exactVersion is a version that names one release: no range, no wildcard, no tag.
	exactVersion = regexp.MustCompile(`^v?\d+\.\d+\.\d+([.+-][0-9A-Za-z.+-]*)?$`)
	// notExpressible is an entry of the list NOT_EXPRESSIBLE of the web provider suite.
	notExpressible = regexp.MustCompile(`(?m)^\s+\['[^\n]*', \d+, [A-Z_]+\],$`)
)

func providerTests(parts ...string) string {
	return filepath.Join(append([]string{"..", ""}, parts...)...)
}

func readFile(t *testing.T, parts ...string) string {
	t.Helper()

	raw, err := os.ReadFile(providerTests(parts...))
	require.NoError(t, err)

	return string(raw)
}

// pinned returns the version the first match of the pattern gives, and checks that it is exact.
func pinned(t *testing.T, what, text, pattern string) string {
	t.Helper()

	match := regexp.MustCompile(pattern).FindStringSubmatch(text)
	require.Len(t, match, 2, "%s: no version found", what)
	assert.Regexp(t, exactVersion, match[1], "%s: the version is not exact", what)

	return strings.TrimPrefix(match[1], "v")
}

func goMod(t *testing.T, module string) string {
	t.Helper()

	return pinned(t, module, readFile(t, "go-integration-tests", "go.mod"), `(?m)^\s*`+regexp.QuoteMeta(module)+` (\S+)$`)
}

func npm(t *testing.T, dir, name string) string {
	t.Helper()

	var manifest struct {
		Dependencies    map[string]string `json:"dependencies"`
		DevDependencies map[string]string `json:"devDependencies"`
	}

	require.NoError(t, json.Unmarshal([]byte(readFile(t, dir, "package.json")), &manifest))

	version, ok := manifest.Dependencies[name]
	require.True(t, ok, "%s: %s is not a dependency", dir, name)
	assert.Regexp(t, exactVersion, version, "%s: %s is not pinned exactly", dir, name)

	return version
}

func maven(t *testing.T, dir, artifact string) string {
	t.Helper()

	return pinned(t, dir+" "+artifact, readFile(t, dir, "pom.xml"),
		`<artifactId>`+regexp.QuoteMeta(artifact)+`</artifactId>\s*<version>([^<]+)</version>`)
}

func nuget(t *testing.T, project, pkg string) string {
	t.Helper()

	return pinned(t, project+" "+pkg, readFile(t, project),
		`<PackageReference Include="`+regexp.QuoteMeta(pkg)+`" Version="([^"]+)"`)
}

func pip(t *testing.T, file, pkg string) string {
	t.Helper()

	return pinned(t, file+" "+pkg, readFile(t, "ofrep-python", file), `(?m)^`+regexp.QuoteMeta(pkg)+`==(\S+?)(?: \\)?$`)
}

// compatibilityTable is the table of the compatibility page: one row per client, with the version of its package and
// of its SDK read from the manifests of the suites, and the counts read from the scenario files and the suites.
func compatibilityTable(t *testing.T) string {
	t.Helper()

	scenarios := len(loadScenarios(t))
	sequences := loadSequences(t)
	steps := 0

	for idx := range sequences.Sequences {
		steps += len(sequences.Sequences[idx].Steps)
	}

	listed := len(notExpressible.FindAllString(readFile(t, "ofrep-js-web", "provider.test.js"), -1))

	var answers struct {
		Providers map[string]struct {
			Answers map[string]json.RawMessage `json:"answers"`
		} `json:"providers"`
	}

	require.NoError(t, json.Unmarshal([]byte(readFile(t, "ofrep-scenarios", "provider-answers.json")), &answers))

	all := fmt.Sprintf("all %d scenarios", scenarios)
	oneByOne := "one flag per call: no bulk request, no `ETag`, no change stream"
	notApplicable := "not applicable: " + oneByOne
	noTracking := "none: OFREP has no tracking endpoint"
	evaluation := func(n int) string {
		if n == 0 {
			return all + " (single evaluation): value, variant, reason, error code and flag metadata of every one"
		}

		return fmt.Sprintf("%s (single evaluation): value, variant, reason, error code and flag metadata of every one, "+
			"except the %d scenarios where the provider answers differently (`ofrep-scenarios/provider-answers.json`)", all, n)
	}

	goff := "bool, string, int, float and object: match, disabled, not found, type mismatch; error codes; API key"
	goffExtras := "tracking event, evaluation event and bulk configuration (in process evaluation) with exact fields and values; " +
		"flag change"

	type row struct{ client, pkg, sdk, covers, bulk, change, tracking string }

	rows := []row{
		{
			"Go, OFREP", "`github.com/open-feature/go-sdk-contrib/providers/ofrep` " + goMod(t, "github.com/open-feature/go-sdk-contrib/providers/ofrep"),
			"`go-sdk` " + goMod(t, "github.com/open-feature/go-sdk"), evaluation(0), oneByOne, notApplicable, noTracking,
		},
		{
			"JavaScript server, OFREP", "`@openfeature/ofrep-provider` " + npm(t, "ofrep-js-server", "@openfeature/ofrep-provider"),
			"`@openfeature/server-sdk` " + npm(t, "ofrep-js-server", "@openfeature/server-sdk"), evaluation(0), oneByOne, notApplicable, noTracking,
		},
		{
			"JavaScript web, OFREP", "`@openfeature/ofrep-web-provider` " + npm(t, "ofrep-js-web", "@openfeature/ofrep-web-provider"),
			"`@openfeature/web-sdk` " + npm(t, "ofrep-js-web", "@openfeature/web-sdk"),
			all + " (one context change each): value, variant, reason, error code and flag metadata",
			fmt.Sprintf("the provider's own bulk evaluation, `ETag` and `If-None-Match`; all %d sequences, %d of %d steps"+
				" (the %d others send a request this provider cannot send, see `ofrep-scenarios/README.md`)",
				len(sequences.Sequences), steps-listed, steps, listed),
			"`ConfigurationChanged` after a published change, through the change stream the bulk answer advertises", noTracking,
		},
		{
			"Java, OFREP", "`dev.openfeature.contrib.providers:ofrep` " + maven(t, "ofrep-java-tests", "ofrep"),
			"`dev.openfeature:sdk` " + maven(t, "ofrep-java-tests", "sdk"), evaluation(len(answers.Providers["java"].Answers)),
			oneByOne, notApplicable, noTracking,
		},
		{
			".NET, OFREP", "`OpenFeature.Providers.Ofrep` " + nuget(t, filepath.Join("ofrep-dotnet-tests", "OfrepTests.csproj"), "OpenFeature.Providers.Ofrep"),
			"`OpenFeature` " + nuget(t, filepath.Join("ofrep-dotnet-tests", "OfrepTests.csproj"), "OpenFeature"),
			evaluation(len(answers.Providers["dotnet"].Answers)), oneByOne, notApplicable, noTracking,
		},
		{
			"Python, OFREP", "`openfeature-provider-ofrep` " + pip(t, "requirements.in", "openfeature-provider-ofrep"),
			"`openfeature-sdk` " + pip(t, "requirements.txt", "openfeature-sdk"), evaluation(0), oneByOne, notApplicable, noTracking,
		},
		{
			"Go, GO Feature Flag", "`github.com/open-feature/go-sdk-contrib/providers/go-feature-flag` " + goMod(t, "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag"),
			"`go-sdk` " + goMod(t, "github.com/open-feature/go-sdk"), goff + "; " + goffExtras,
			"in process evaluation from the bulk configuration (`/v1/flag/configuration`)", "polling: `ProviderConfigChange` after a published change, then the new value",
			"`Track`: the event reaches an exporter of event type `tracking`",
		},
		{
			"JavaScript, GO Feature Flag", "`@openfeature/go-feature-flag-provider` " + npm(t, "js-integration-tests", "@openfeature/go-feature-flag-provider"),
			"`@openfeature/server-sdk` " + npm(t, "js-integration-tests", "@openfeature/server-sdk"), goff + "; " + goffExtras,
			"in process evaluation from the bulk configuration", "polling: `ConfigurationChanged` naming the changed flag, then the new value",
			"`track`: the event reaches an exporter of event type `tracking`",
		},
		{
			"Java, GO Feature Flag", "`dev.openfeature.contrib.providers:go-feature-flag` " + maven(t, "java-integration-tests", "go-feature-flag"),
			"`dev.openfeature:sdk` " + maven(t, "java-integration-tests", "sdk"), goff + "; " + goffExtras,
			"in process evaluation from the bulk configuration", "polling: configuration changed event naming the changed flag, then the new value",
			"`track`: the event reaches an exporter of event type `tracking`",
		},
		{
			".NET, GO Feature Flag (earlier package)", "`OpenFeature.Contrib.GOFeatureFlag` " + nuget(t, filepath.Join("dotnet-integration-tests", "ProviderTests", "ProviderTests.csproj"), "OpenFeature.Contrib.GOFeatureFlag"),
			"`OpenFeature` " + nuget(t, filepath.Join("dotnet-integration-tests", "ProviderTests", "ProviderTests.csproj"), "OpenFeature"),
			goff, "none: the package has no in process evaluation", "none: the package has no change detection", "none: the package has no tracking",
		},
		{
			".NET, GO Feature Flag", "`OpenFeature.Providers.GOFeatureFlag` " + nuget(t, filepath.Join("dotnet-integration-tests", "ExtrasTests", "ExtrasTests.csproj"), "OpenFeature.Providers.GOFeatureFlag"),
			"`OpenFeature` " + nuget(t, filepath.Join("dotnet-integration-tests", "ExtrasTests", "ExtrasTests.csproj"), "OpenFeature"),
			goffExtras, "in process evaluation from the bulk configuration", "polling: configuration changed event (it names no flag), then the new value",
			"`Track`: the event reaches an exporter of event type `tracking`",
		},
	}

	var table strings.Builder

	table.WriteString("| Client | Package and version | SDK | Evaluation, errors, metadata | Bulk and `ETag` | Change notification | Tracking |\n")
	table.WriteString("| --- | --- | --- | --- | --- | --- | --- |\n")

	for _, r := range rows {
		fmt.Fprintf(&table, "| %s | %s | %s | %s | %s | %s | %s |\n", r.client, r.pkg, r.sdk, r.covers, r.bulk, r.change, r.tracking)
	}

	return table.String()
}

// The compatibility page holds the table the manifests of the suites and the scenario files give: a version or a
// scenario added to them cannot leave the page behind. Every package of the table is pinned to one release.
func TestClientCompatibilityPageHoldsTheTableOfTheSuites(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "relay-proxy", "client-compatibility.md"))
	require.NoError(t, err)

	page := string(raw)
	start, end := strings.Index(page, tableStart), strings.Index(page, tableEnd)
	require.True(t, start >= 0 && end > start, "the page has no table between %s and %s", tableStart, tableEnd)

	got := strings.TrimSpace(page[start+len(tableStart) : end])
	want := strings.TrimSpace(compatibilityTable(t))

	assert.Equal(t, want, got, "the table of the page is out of date; it must be exactly:\n%s", want)
}
