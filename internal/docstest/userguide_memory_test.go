package docstest_test

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const (
	deploymentPage = docsRoot + "/userguide/relay-proxy/deployment.md"
	// containerLimitMiB is the memory limit of the pod that the Memory and GC section talks about (`256Mi`).
	containerLimitMiB = 256
)

// memoryLimitSyntax is the text GOMEMLIMIT takes: a whole number and a unit of bytes.
var memoryLimitSyntax = regexp.MustCompile(`^(\d+)(B|KiB|MiB|GiB|TiB)$`)

// The container environment of the Memory and GC section is valid: GOGC is a whole number, GOMEMLIMIT is in the form
// the Go runtime reads, and the limit leaves room below the limit of the container.
func TestDeploymentMemoryExampleIsValid(t *testing.T) {
	t.Parallel()

	var env []struct {
		Name  string `yaml:"name"`
		Value string `yaml:"value"`
	}

	found := false

	for _, block := range fences(t, deploymentPage) {
		if block.lang != langYAML || !strings.Contains(block.body, "GOMEMLIMIT") {
			continue
		}

		var doc struct {
			Env []struct {
				Name  string `yaml:"name"`
				Value string `yaml:"value"`
			} `yaml:"env"`
		}

		require.NoError(t, yaml.Unmarshal([]byte(block.body), &doc), block.name())

		env = doc.Env
		found = true
	}

	require.True(t, found, "the Memory and GC section shows a container environment")

	values := map[string]string{}

	for _, entry := range env {
		values[entry.Name] = entry.Value
	}

	gogc, err := strconv.Atoi(values["GOGC"])
	require.NoError(t, err, "GOGC is a whole number")
	assert.Positive(t, gogc)

	match := memoryLimitSyntax.FindStringSubmatch(values["GOMEMLIMIT"])
	require.NotNil(t, match, "GOMEMLIMIT %q is in the form of the Go runtime", values["GOMEMLIMIT"])

	amount, err := strconv.Atoi(match[1])
	require.NoError(t, err)

	assert.Equal(t, "MiB", match[2], "the example is in MiB, as the page says")
	assert.Less(t, amount, containerLimitMiB, "the soft limit stays below the container limit")
}
