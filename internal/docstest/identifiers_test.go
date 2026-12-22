package docstest_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentobs"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

const repoRoot = "../.."

var (
	codeSpan   = regexp.MustCompile("`([^`\n]+)`")
	closedCode = regexp.MustCompile(`^[a-z]+(-[a-z]+)+$`)
	jsonTag    = regexp.MustCompile(`json:"([A-Za-z0-9_]+)[,"]`)
)

var fqName = regexp.MustCompile(`fqName: "([^"]+)"`)

// sourceIndex is the names of the json tags and the text of the Go files of the program (no tests).
type sourceIndex struct {
	tags map[string]bool
	text string
}

// namesOnly is a registry that records the names of the metrics that are registered on it.
type namesOnly struct{ names map[string]bool }

// identifierPages are the pages that quote metrics, fields, codes and log messages of the code.
func identifierPages() []string {
	return []string{
		guideRoot + "/reference/runbook.md",
		guideRoot + "/relay-proxy/security.md",
		guideRoot + "/reference/live-reload.md",
		guideRoot + "/reference/picking-up-changes.md",
	}
}

func loadSources(t *testing.T) *sourceIndex {
	t.Helper()

	var text strings.Builder

	index := &sourceIndex{tags: map[string]bool{}}

	err := filepath.WalkDir(repoRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if entry.IsDir() {
			switch entry.Name() {
			case "node_modules", ".git", "vendor", "docs":
				return filepath.SkipDir
			}

			return nil
		}

		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return fmt.Errorf("read file: %w", readErr)
		}

		_, _ = text.Write(raw)

		for _, match := range jsonTag.FindAllSubmatch(raw, -1) {
			index.tags[string(match[1])] = true
		}

		return nil
	})
	require.NoError(t, err)

	index.text = text.String()
	require.NotEmpty(t, index.text)

	return index
}

func (n *namesOnly) Register(c prometheus.Collector) error {
	descs := make(chan *prometheus.Desc, 64)

	go func() {
		c.Describe(descs)
		close(descs)
	}()

	for desc := range descs {
		if match := fqName.FindStringSubmatch(desc.String()); match != nil {
			n.names[match[1]] = true
		}
	}

	return nil
}

func (n *namesOnly) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		//nolint:errcheck // error is intentionally ignored; test asserts resulting state or logs
		_ = n.Register(c)
	}
}

func (*namesOnly) Unregister(prometheus.Collector) bool { return false }

// metricNames returns the names of the metrics that the relay registers for the flag sources: the reader, the S3
// requests and the status of the configuration.
func metricNames(t *testing.T) map[string]bool {
	t.Helper()

	reg := &namesOnly{names: map[string]bool{}}

	_, err := metric.NewFlagSource(reg, func() metric.FlagSourceStatus { return metric.FlagSourceStatus{} })
	require.NoError(t, err)

	_, err = adaptermetric.NewS3Requests(reg)
	require.NoError(t, err)

	for _, name := range corehttp.MetricNames() {
		reg.names[name] = true
	}

	for _, name := range corehttp.SegmentMetricNames() {
		reg.names[name] = true
	}

	for _, name := range []string{segmentobs.MetricLookups, segmentobs.MetricDuration, segmentobs.MetricUnknown} {
		reg.names[name] = true
	}

	require.NotEmpty(t, reg.names)

	return reg.names
}

// Every identifier that a page quotes exists in the code: a metric (`semaphore_...`), a field of `/info` (`config...`),
// a log message (a quoted text) and a closed code (words joined by hyphens).
func TestQuotedIdentifiersExistInTheCode(t *testing.T) {
	t.Parallel()

	src := loadSources(t)
	metrics := metricNames(t)

	var missing []string

	for _, page := range identifierPages() {
		raw, err := os.ReadFile(page)
		require.NoError(t, err)

		checked := 0

		for _, match := range codeSpan.FindAllStringSubmatch(string(raw), -1) {
			token := match[1]

			var found bool

			switch {
			case strings.HasPrefix(token, "semaphore_"):
				name, _, _ := strings.Cut(token, "{")
				found = metrics[name]
			case strings.HasPrefix(token, "config."):
				found = true

				for segment := range strings.SplitSeq(strings.ReplaceAll(token, "[]", ""), ".") {
					found = found && src.tags[segment]
				}
			case strings.HasPrefix(token, `"`) && strings.HasSuffix(token, `"`):
				found = strings.Contains(src.text, strings.Trim(token, `"`))
			case closedCode.MatchString(token) && !strings.HasPrefix(token, "semaphore-"):
				found = strings.Contains(src.text, `"`+token+`"`)
			default:
				continue
			}

			checked++

			if !found {
				missing = append(missing, page+": "+token)
			}
		}

		assert.Positive(t, checked, "%s quotes identifiers of the code", page)
	}

	assert.Empty(t, missing, "identifiers that the code does not have")
}

// The matcher classifies a token as the page convention says.
func TestIdentifierConventions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		word string
		want bool
	}{
		{word: "checksum-mismatch", want: true},
		{word: "semaphore-cli", want: true},
		{word: "Plain", want: false},
		{word: "two words", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.word, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, closedCode.MatchString(tt.word))
		})
	}
}

// registeredMetricNames returns the names of the series that the relay registers on its own registry, from the
// descriptions of the collectors (no scrape, so no source is read).
func registeredMetricNames(t *testing.T) map[string]bool {
	t.Helper()

	reg := &namesOnly{names: map[string]bool{}}

	_, err := metric.NewFlagSource(reg, func() metric.FlagSourceStatus { return metric.FlagSourceStatus{} })
	require.NoError(t, err)

	_, err = adaptermetric.NewS3Requests(reg)
	require.NoError(t, err)

	_, err = adaptermetric.NewConnectionChecks(reg)
	require.NoError(t, err)

	_, err = adaptermetric.NewEventAccelerator(reg, "events", nil)
	require.NoError(t, err)

	_, err = metric.NewStreams(reg, func() stream.Stats { return stream.Stats{} })
	require.NoError(t, err)

	_, err = metric.NewWebsocketBroadcast(reg, func() stream.WebsocketStats { return stream.WebsocketStats{} })
	require.NoError(t, err)

	collectors := []prometheus.Collector{
		corehttp.NewConfigCollector(nil),
		corehttp.NewSegmentCollector(nil),
		events.NewCollector(nil),
		segmentobs.New(segmentobs.Options{PerSegment: true}),
	}
	for _, collector := range collectors {
		require.NoError(t, reg.Register(collector))
	}

	custom, err := metric.NewMetrics()
	require.NoError(t, err)

	require.NoError(t, reg.Register(custom.Registry))

	return reg.names
}

// The metrics page lists every series that the relay registers, so a new metric needs a row.
func TestMetricsPageListsEveryMetric(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(guideRoot + "/relay-proxy/probes-and-metrics.md")
	require.NoError(t, err)

	page := string(raw)
	names := registeredMetricNames(t)
	require.Contains(t, names, "semaphore_flag_evaluations_total")
	require.Contains(t, names, "semaphore_exporter_state")

	var missing []string

	for name := range names {
		if strings.HasPrefix(name, "semaphore_") && !strings.Contains(page, "`"+name+"`") &&
			!strings.Contains(page, "`"+name+"{") {
			missing = append(missing, name)
		}
	}

	assert.Empty(t, missing, "metrics that the page probes-and-metrics.md does not list")
}
