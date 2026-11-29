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

	return pinned(
		t,
		module,
		readFile(t, "go-integration-tests", "go.mod"),
		`(?m)^\s*`+regexp.QuoteMeta(module)+` (\S+)$`,
	)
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

// clientRow is a row of the compatibility table.
type clientRow struct {
	client, pkg, sdk, covers, bulk, change, tracking string
}

func (r *clientRow) String() string {
	return fmt.Sprintf("| %s | %s | %s | %s | %s | %s | %s |\n",
		r.client, r.pkg, r.sdk, r.covers, r.bulk, r.change, r.tracking)
}

const (
	oneByOne   = "one flag per call: no bulk request, no `ETag`, no change stream"
	noTracking = "none: OFREP has no tracking endpoint"
	inProcess  = "in process evaluation from the bulk configuration"
	goffTypes  = "bool, string, int, float and object: match, disabled, not found, type mismatch; error codes; API key"
	goffExtras = "tracking event, evaluation event and bulk configuration (in process evaluation) " +
		"with exact fields and values; flag change"
	trackingEvent = "the event reaches an exporter of event type `tracking`"
)

// ofrepRows are the rows of the OFREP providers.
func ofrepRows(t *testing.T) []clientRow {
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
	single := all + " (single evaluation): value, variant, reason, error code and flag metadata of every one"
	differing := func(provider string) string {
		return fmt.Sprintf("%s, except the %d scenarios where the provider answers differently "+
			"(`ofrep-scenarios/provider-answers.json`)", single, len(answers.Providers[provider].Answers))
	}
	notApplicable := "not applicable: " + oneByOne
	goSDK := "`go-sdk` " + goMod(t, "github.com/open-feature/go-sdk")
	serverSDK := "`@openfeature/server-sdk` " + npm(t, "ofrep-js-server", "@openfeature/server-sdk")
	dotnetOfrep := filepath.Join("ofrep-dotnet-tests", "OfrepTests.csproj")

	return []clientRow{
		{
			"Go, OFREP", "`github.com/open-feature/go-sdk-contrib/providers/ofrep` " +
				goMod(t, "github.com/open-feature/go-sdk-contrib/providers/ofrep"),
			goSDK, single, oneByOne, notApplicable, noTracking,
		},
		{
			"JavaScript server, OFREP",
			"`@openfeature/ofrep-provider` " + npm(t, "ofrep-js-server", "@openfeature/ofrep-provider"),
			serverSDK, single, oneByOne, notApplicable, noTracking,
		},
		{
			"JavaScript web, OFREP",
			"`@openfeature/ofrep-web-provider` " + npm(t, "ofrep-js-web", "@openfeature/ofrep-web-provider"),
			"`@openfeature/web-sdk` " + npm(t, "ofrep-js-web", "@openfeature/web-sdk"),
			all + " (one context change each): value, variant, reason, error code and flag metadata",
			fmt.Sprintf("the provider's own bulk evaluation, `ETag` and `If-None-Match`; all %d sequences, "+
				"%d of %d steps (the %d others send a request this provider cannot send, see "+
				"`ofrep-scenarios/README.md`)", len(sequences.Sequences), steps-listed, steps, listed),
			"`ConfigurationChanged` after a published change, through the change stream the bulk answer advertises",
			noTracking,
		},
		{
			"Java, OFREP", "`dev.openfeature.contrib.providers:ofrep` " + maven(t, "ofrep-java-tests", "ofrep"),
			"`dev.openfeature:sdk` " + maven(t, "ofrep-java-tests", "sdk"), differing("java"),
			oneByOne, notApplicable, noTracking,
		},
		{
			".NET, OFREP", "`OpenFeature.Providers.Ofrep` " + nuget(t, dotnetOfrep, "OpenFeature.Providers.Ofrep"),
			"`OpenFeature` " + nuget(t, dotnetOfrep, "OpenFeature"), differing("dotnet"),
			oneByOne, notApplicable, noTracking,
		},
		{
			"Python, OFREP", "`openfeature-provider-ofrep` " + pip(t, "requirements.in", "openfeature-provider-ofrep"),
			"`openfeature-sdk` " + pip(t, "requirements.txt", "openfeature-sdk"), single,
			oneByOne, notApplicable, noTracking,
		},
	}
}

// goffRows are the rows of the GO Feature Flag providers.
func goffRows(t *testing.T) []clientRow {
	t.Helper()

	goSDK := "`go-sdk` " + goMod(t, "github.com/open-feature/go-sdk")
	serverSDK := "`@openfeature/server-sdk` " + npm(t, "js-integration-tests", "@openfeature/server-sdk")
	javaSDK := "`dev.openfeature:sdk` " + maven(t, "java-integration-tests", "sdk")
	earlier := filepath.Join("dotnet-integration-tests", "ProviderTests", "ProviderTests.csproj")
	current := filepath.Join("dotnet-integration-tests", "ExtrasTests", "ExtrasTests.csproj")
	goff := "`github.com/open-feature/go-sdk-contrib/providers/go-feature-flag` " +
		goMod(t, "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag")

	return []clientRow{
		{
			"Go, GO Feature Flag", goff, goSDK, goffTypes + "; " + goffExtras,
			inProcess + " (`/v1/flag/configuration`)",
			"polling: `ProviderConfigChange` after a published change, then the new value",
			"`Track`: " + trackingEvent,
		},
		{
			"JavaScript, GO Feature Flag",
			"`@openfeature/go-feature-flag-provider` " + npm(
				t,
				"js-integration-tests",
				"@openfeature/go-feature-flag-provider",
			),
			serverSDK,
			goffTypes + "; " + goffExtras,
			inProcess,
			"polling: `ConfigurationChanged` naming the changed flag, then the new value",
			"`track`: " + trackingEvent,
		},
		{
			"JavaScript web, GO Feature Flag",
			"`@openfeature/go-feature-flag-web-provider` " +
				npm(t, "js-web-integration-tests", "@openfeature/go-feature-flag-web-provider"),
			"`@openfeature/web-sdk` " + npm(t, "js-web-integration-tests", "@openfeature/web-sdk"),
			"every flag of the context from the bulk answer: value, variant, reason, error code; tracking event",
			"`POST /v1/allflags`: all the flags of the context in one call",
			"WebSocket and server sent events: `ConfigurationChanged` naming the changed flag, then the new value",
			"`track`: " + trackingEvent,
		},
		{
			"Java, GO Feature Flag",
			"`dev.openfeature.contrib.providers:go-feature-flag` " + maven(
				t,
				"java-integration-tests",
				"go-feature-flag",
			),
			javaSDK,
			goffTypes + "; " + goffExtras,
			inProcess,
			"polling: configuration changed event naming the changed flag, then the new value",
			"`track`: " + trackingEvent,
		},
		{
			".NET, GO Feature Flag (earlier package)",
			"`OpenFeature.Contrib.GOFeatureFlag` " + nuget(t, earlier, "OpenFeature.Contrib.GOFeatureFlag"),
			"`OpenFeature` " + nuget(t, earlier, "OpenFeature"), goffTypes,
			"none: the package has no in process evaluation", "none: the package has no change detection",
			"none: the package has no tracking",
		},
		{
			".NET, GO Feature Flag",
			"`OpenFeature.Providers.GOFeatureFlag` " + nuget(t, current, "OpenFeature.Providers.GOFeatureFlag"),
			"`OpenFeature` " + nuget(t, current, "OpenFeature"), goffExtras, inProcess,
			"polling: configuration changed event (it names no flag), then the new value",
			"`Track`: " + trackingEvent,
		},
	}
}

// compatibilityTable is the table of the compatibility page: one row per client, with the version of its package and
// of its SDK read from the manifests of the suites, and the counts read from the scenario files and the suites.
func compatibilityTable(t *testing.T) string {
	t.Helper()

	var table strings.Builder

	table.WriteString("| Client | Package and version | SDK | Evaluation, errors, metadata | Bulk and `ETag` | " +
		"Change notification | Tracking |\n")
	table.WriteString("| --- | --- | --- | --- | --- | --- | --- |\n")

	for _, rows := range [][]clientRow{ofrepRows(t), goffRows(t)} {
		for idx := range rows {
			table.WriteString(rows[idx].String())
		}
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
