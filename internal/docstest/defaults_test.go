package docstest_test

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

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
