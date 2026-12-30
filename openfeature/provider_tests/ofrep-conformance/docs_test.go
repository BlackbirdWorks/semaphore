package ofrepconformance_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	tableStart = "<!-- compatibility-table:start -->"
	tableEnd   = "<!-- compatibility-table:end -->"
)

const (
	none          = "none"
	oneByOne      = "none: one flag per call"
	noTracking    = "none: OFREP has no tracking endpoint"
	inProcess     = "in process evaluation from the bulk configuration"
	goffTypes     = "bool, string, int, float and object; error codes; API key"
	goffExtras    = "tracking and evaluation events; in process evaluation; flag change"
	trackingEvent = "the event reaches an exporter of event type `tracking`"
)

// clientRow is a row of the compatibility table.
type clientRow struct {
	client, pkg, sdk, covers, bulk, change, tracking string
}

func providerTests(parts ...string) string {
	return filepath.Join(append([]string{"..", ""}, parts...)...)
}

func readFile(t *testing.T, parts ...string) string {
	t.Helper()

	raw, err := os.ReadFile(providerTests(parts...))
	require.NoError(t, err)

	return string(raw)
}

// packageCell and sdkCell are the package and the SDK of a client, as the table writes them.
func packageCell(client string) string {
	pin := providerPins()[client]

	return "`" + pin.pkg + "` " + pin.version
}

func sdkCell(client string) string {
	pin := providerPins()[client]

	return "`" + strings.TrimPrefix(pin.sdk, "github.com/open-feature/") + "` " + pin.sdkVersion
}

func (r *clientRow) String() string {
	return fmt.Sprintf("| %s | %s | %s | %s | %s | %s | %s |\n",
		r.client, r.pkg, r.sdk, r.covers, r.bulk, r.change, r.tracking)
}

// ofrepRows are the rows of the OFREP providers.
func ofrepRows(t *testing.T) []clientRow {
	t.Helper()

	scenarios := len(loadScenarios(t))
	sequences := loadSequences(t)
	steps := 0

	for idx := range sequences.Sequences {
		steps += len(sequences.Sequences[idx].Steps)
	}

	listed := 0
	for _, skipped := range notExpressibleSteps() {
		listed += len(skipped)
	}

	var answers struct {
		Providers map[string]struct {
			Answers map[string]jsontext.Value `json:"answers"`
		} `json:"providers"`
	}

	require.NoError(
		t,
		json.Unmarshal([]byte(readFile(t, "ofrep-scenarios", "provider-answers.json")), &answers, jsonkit.Lenient()),
	)

	all := fmt.Sprintf("all %d scenarios", scenarios)
	single := all + ": value, variant, reason, error code and flag metadata"
	differing := func(provider string) string {
		return fmt.Sprintf("%s, except %d where the provider answers differently (see the limits below)",
			single, len(answers.Providers[provider].Answers))
	}
	notApplicable := none

	return []clientRow{
		{
			"Go, OFREP", packageCell("go/ofrep"), sdkCell("go/ofrep"), single,
			oneByOne, notApplicable, noTracking,
		},
		{
			"JavaScript server, OFREP", packageCell("js/ofrep-server"), sdkCell("js/ofrep-server"), single,
			oneByOne, notApplicable, noTracking,
		},
		{
			"JavaScript web, OFREP", packageCell("js/ofrep-web"), sdkCell("js/ofrep-web"), single,
			fmt.Sprintf("bulk evaluation and `ETag`: all %d sequences, %d of %d steps (the others send a request "+
				"this provider cannot send)", len(sequences.Sequences), steps-listed, steps),
			"`ConfigurationChanged` after a change in a flag file, through the change stream",
			noTracking,
		},
		{
			"Java, OFREP", packageCell("java/ofrep"), sdkCell("java/ofrep"), differing("java"),
			oneByOne, notApplicable, noTracking,
		},
		{
			".NET, OFREP", packageCell("dotnet/ofrep"), sdkCell("dotnet/ofrep"), single,
			oneByOne, notApplicable, noTracking,
		},
		{
			"Python, OFREP", packageCell("python/ofrep"), sdkCell("python/ofrep"), single,
			oneByOne, notApplicable, noTracking,
		},
	}
}

// goffRows are the rows of the GO Feature Flag providers.
func goffRows() []clientRow {
	return []clientRow{
		{
			"Go, GO Feature Flag", packageCell("go/goff"), sdkCell("go/goff"), goffTypes + "; " + goffExtras,
			inProcess + " (`/v1/flag/configuration`)",
			"polling: `ProviderConfigChange` after a published change, then the new value",
			"`Track`: " + trackingEvent,
		},
		{
			"JavaScript, GO Feature Flag", packageCell("js/goff"), sdkCell("js/goff"), goffTypes + "; " + goffExtras,
			inProcess,
			"polling: `ConfigurationChanged` naming the changed flag, then the new value",
			"`track`: " + trackingEvent,
		},
		{
			"JavaScript web, GO Feature Flag", packageCell("js/goff-web"), sdkCell("js/goff-web"),
			"every flag of the context from the bulk answer: value, variant, reason, error code; tracking event",
			"`POST /v1/allflags`: all the flags of the context in one call",
			"WebSocket and server sent events: `ConfigurationChanged` naming the changed flag, then the new value",
			"`track`: " + trackingEvent,
		},
		{
			"Java, GO Feature Flag", packageCell("java/goff"), sdkCell("java/goff"), goffTypes + "; " + goffExtras,
			inProcess,
			"polling: configuration changed event naming the changed flag, then the new value",
			"`track`: " + trackingEvent,
		},
		{
			".NET, GO Feature Flag (earlier package)", packageCell("dotnet/goff-contrib"),
			sdkCell("dotnet/goff-contrib"), goffTypes,
			none, none, none,
		},
		{
			".NET, GO Feature Flag", packageCell("dotnet/goff"), sdkCell("dotnet/goff"), goffExtras, inProcess,
			"polling: configuration changed event (it names no flag)",
			"`Track`: " + trackingEvent,
		},
	}
}

// compatibilityTable is the table of the compatibility page: one row per client, with the version of its package and
// of its SDK from providerPins, and the counts read from the scenario files.
func compatibilityTable(t *testing.T) string {
	t.Helper()

	var table strings.Builder

	_, _ = table.WriteString(
		"| Client | Package and version | SDK | Evaluation, errors, metadata | Bulk and `ETag` | " +
			"Change notification | Tracking |\n",
	)
	_, _ = table.WriteString("| --- | --- | --- | --- | --- | --- | --- |\n")

	for _, rows := range [][]clientRow{ofrepRows(t), goffRows()} {
		for idx := range rows {
			_, _ = table.WriteString(rows[idx].String())
		}
	}

	return table.String()
}

// The compatibility page holds the table the pins and the scenario files give: a version or a
// scenario added to them cannot leave the page behind. Every package of the table is pinned to one release.
func TestClientCompatibilityPageHoldsTheTableOfTheSuites(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(
		filepath.Join("..", "..", "..", "docs", "userguide", "reference", "client-compatibility.md"),
	)
	require.NoError(t, err)

	page := string(raw)
	start, end := strings.Index(page, tableStart), strings.Index(page, tableEnd)
	require.True(t, start >= 0 && end > start, "the page has no table between %s and %s", tableStart, tableEnd)

	got := strings.TrimSpace(page[start+len(tableStart) : end])
	want := strings.TrimSpace(compatibilityTable(t))

	assert.Equal(t, want, got, "the table of the page is out of date; it must be exactly:\n%s", want)
}
