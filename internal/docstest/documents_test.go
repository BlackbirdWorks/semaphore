package docstest_test

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// markerFragment marks a block that shows part of a document: the test skips it.
const markerFragment = "fragment"

const (
	kindManifest = "Manifest"
	kindFlagSet  = "FlagSet"
	kindSegments = "Segments"
)

var documentKind = regexp.MustCompile(
	`(?m)^kind:\s*(Manifest|FlagSet|Segments)\s*$|"kind"\s*:\s*"(Manifest|FlagSet|Segments)"`,
)

// document is a manifest, flag-set or segments document found on a page.
type document struct {
	name string
	kind string
	body string
}

// kindOf returns the control-plane kind that a block declares, or "".
func kindOf(body string) string {
	match := documentKind.FindStringSubmatch(body)
	if match == nil {
		return ""
	}

	return match[1] + match[2]
}

// documents returns every control-plane document that the pages show whole: a yaml or json block, or a here-document
// of a shell block, with a `kind` of the control plane. A block marked `<!-- docs-test: fragment -->` is skipped.
func documents(t *testing.T) []document {
	t.Helper()

	var out []document

	for _, page := range pages(t) {
		for _, block := range fences(t, page) {
			if block.marker == markerFragment {
				continue
			}

			var bodies []string

			switch block.lang {
			case langYAML, "yml", "json":
				bodies = []string{block.body}
			case langShell, "bash", "sh":
				bodies = append(heredocs(block.body, "YAML"), heredocs(block.body, "JSON")...)
			}

			for _, body := range bodies {
				if kind := kindOf(body); kind != "" {
					out = append(out, document{name: block.name(), kind: kind, body: body})
				}
			}
		}
	}

	return out
}

// Every segments document of the pages (and a manifest or flag-set document, when one is shown) decodes strictly
// (no unknown field) and passes the
// validation of the control-plane package.
func TestDocumentedControlPlaneDocumentsAreValid(t *testing.T) {
	t.Parallel()

	found := map[string]int{}

	for _, doc := range documents(t) {
		found[doc.kind]++

		t.Run(doc.name, func(t *testing.T) {
			t.Parallel()

			data := []byte(doc.body)

			var info controlplane.DecodeInfo

			switch doc.kind {
			case kindManifest:
				parsed, decoded, err := controlplane.UnmarshalManifest(data)
				require.NoError(t, err)
				require.NoError(t, controlplane.ValidateManifest(parsed))

				info = decoded
			case kindFlagSet:
				parsed, decoded, err := controlplane.UnmarshalFlagSet(data)
				require.NoError(t, err)
				require.NoError(t, controlplane.ValidateFlagSet(parsed, nil))

				info = decoded
			default:
				parsed, decoded, err := controlplane.UnmarshalSegments(data)
				require.NoError(t, err)
				require.NoError(t, controlplane.ValidateSegments(parsed))

				info = decoded
			}

			assert.Empty(t, info.UnknownFields)
		})
	}

	// the relay reads flag set files, flag files and segments files: no page teaches a manifest any more
	assert.Positive(t, found[kindSegments], "the pages show a %s document", kindSegments)
}

// The detection finds a document by its top-level kind, in yaml and in json, and nothing else.
func TestDocumentKindDetection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "yaml", body: "apiVersion: semaphore/v1\nkind: FlagSet\n", want: kindFlagSet},
		{name: "json", body: `{"kind": "Manifest"}`, want: kindManifest},
		{name: "other kind", body: "kind: Deployment\n", want: ""},
		{name: "indented", body: "  kind: Segments\n", want: ""},
		{name: "marker word", body: strings.Repeat("x", 3), want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, kindOf(tt.body))
		})
	}
}

const pollingPage = docsRoot + "/concepts/picking-up-changes.md"

// settingDefault is the default that the table of the page gives for a setting.
func settingDefault(t *testing.T, setting string) string {
	t.Helper()

	raw, err := os.ReadFile(pollingPage)
	require.NoError(t, err)

	for line := range strings.SplitSeq(string(raw), "\n") {
		cells := strings.Split(strings.Trim(line, "| "), "|")
		if len(cells) == 3 && strings.Trim(strings.TrimSpace(cells[0]), "`") == setting {
			return strings.Trim(strings.TrimSpace(cells[2]), "`")
		}
	}

	require.FailNow(t, "the setting is not in the table", setting)

	return ""
}

// The table of the settings of the polling page states the defaults of the code, and the change source and the
// bootstrap file agree on them. (The page replaces the request budget tables of the published way, which a formula
// pinned.)
func TestPollingPageStatesTheDefaultsOfTheCode(t *testing.T) {
	t.Parallel()

	assert.Equal(t, polling.DefaultPollInterval, bootstrap.DefaultPollInterval, "the source and the file agree")
	assert.InDelta(t, polling.DefaultJitter, bootstrap.DefaultJitter, 0)
	assert.Equal(t, "60s", settingDefault(t, "flagSets.pollInterval"))
	assert.InDelta(t, 60, polling.DefaultPollInterval.Seconds(), 0, "the page writes 60s")
	assert.Equal(t, strconv.FormatFloat(bootstrap.DefaultJitter, 'f', -1, 64), settingDefault(t, "flagSets.jitter"))
	assert.Equal(t, strconv.Itoa(bootstrap.DefaultMaxObjects), settingDefault(t, "flagSets.maxObjects"))
}

const migrationPage = docsRoot + "/migration/from-go-feature-flag.md"

// The flag file and the flag set file of the migration page are what the relay reads from the bucket: the flag file is
// valid, and the flag set file (read by the loader of the relay) names the key of the old `authorizedKeys.evaluation`
// list and the flag file.
func TestMigrationPageDocuments(t *testing.T) {
	t.Parallel()

	var flagFiles, flagSets int

	for _, block := range fences(t, migrationPage) {
		switch {
		case block.marker == "flags":
			flagFiles++

			flags, _, err := controlplane.UnmarshalFlags([]byte(block.body), controlplane.FormatYAML)
			require.NoError(t, err)
			require.NoError(t, controlplane.ValidateFlags(flags))

		case block.lang == langYAML && strings.HasPrefix(block.body, "apiKeys:"):
			flagSets++

			set, err := flagsource.DecodeSetFile([]byte(block.body))
			require.NoError(t, err)
			assert.Equal(t, []string{"web-key"}, set.APIKeys)
			require.Len(t, set.Flags, 1)
			assert.Equal(t, "flags/flags.yaml", set.Flags[0].Key)
		}
	}

	assert.Equal(t, 1, flagFiles)
	assert.Equal(t, 1, flagSets)
}
