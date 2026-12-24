package corehttp_test

import (
	"fmt"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentobs"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
)

var segmentFamily = regexp.MustCompile("`(semaphore_segment_[a-z_]+)`")

type fixedStatus struct {
	corehttp.NoWork

	status *relaycore.Status
}

// series reads one series of a family of the metrics of the relay by one label; false when there is none.
func series(t *testing.T, rig *v2, family, label, value string) (float64, bool) {
	t.Helper()

	got, found, err := trySeries(rig, family, label, value)
	require.NoError(t, err)

	return got, found
}

// trySeries is series for a function that a poll runs off the test goroutine: it returns the error of the gather
// instead of ending the test, so the caller reports it on its collector.
func trySeries(rig *v2, family, label, value string) (float64, bool, error) {
	families, err := rig.metrics.Registry.Gather()
	if err != nil {
		return 0, false, fmt.Errorf("gather: %w", err)
	}

	for _, fam := range families {
		if fam.GetName() != family {
			continue
		}

		for _, metric := range fam.GetMetric() {
			if label == "" && len(metric.GetLabel()) == 0 {
				return metric.GetGauge().GetValue() + metric.GetCounter().GetValue(), true, nil
			}

			for _, l := range metric.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return metric.GetGauge().GetValue() + metric.GetCounter().GetValue(), true, nil
				}
			}
		}
	}

	return 0, false, nil
}

// The dynamic segments are in /info and in the metrics: the state of each store, the served segments by health, and
// the counters of the resolvers, with no label of a flag set or a segment.
func TestE2E_DynamicSegmentsAreObservable(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocGood)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	cfg := infoOf(t, rig)
	require.Len(t, cfg.SegmentStores, 1)
	assert.Equal(t, "audiences", cfg.SegmentStores[0].Name)
	assert.Equal(t, "redis", cfg.SegmentStores[0].Kind)
	assert.Contains(t, []string{"connecting", "connected"}, cfg.SegmentStores[0].State)

	// a store that nothing has contacted yet reads healthy (see the probes page): the first lookup finds it dead
	code, body := ofrepValue(t, rig, "dyn-flag", "alice")
	require.Equal(t, http.StatusOK, code, string(body))

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		info, infoCode, err := tryInfo(t.Context(), rig)
		if !assert.NoError(collect, err) || !assert.Equal(collect, http.StatusOK, infoCode) ||
			!assert.NotNil(collect, info) {
			return
		}

		counts, _ := findSegments(info)
		if !assert.NotNil(collect, counts) || !assert.NotNil(collect, counts.DynamicStates) {
			return
		}

		assert.Equal(collect, &model.DynamicStatesInfo{Valid: 1, StoreError: 1}, counts.DynamicStates)

		got, found, err := trySeries(rig, "semaphore_segment_dynamic", "status", "store_error")
		if !assert.NoError(collect, err) {
			return
		}

		assert.True(collect, found)
		assert.InDelta(collect, 1, got, 0)
	}, waitBound, time.Millisecond, "the dead store was never seen failing")

	for _, want := range []struct {
		family, label, value string
		wantValue            float64
	}{
		{"semaphore_segment_dynamic", "status", "healthy", 0},
		{"semaphore_segment_lookups_total", "result", "hit", 0},
		{"semaphore_segment_store_failed_calls_total", "", "", 1},
		{"semaphore_segment_breaker_transitions_total", "to", "open", 0},
	} {
		got, found := series(t, rig, want.family, want.label, want.value)
		assert.True(t, found, want.family+" "+want.value)
		assert.InDelta(t, want.wantValue, got, 0)
	}

	for _, state := range []string{"idle", "connecting", "connected", "error"} {
		_, found := series(t, rig, "semaphore_segment_store_state", "state", state)
		assert.True(t, found, state)
	}
}

// A snapshot segment that was never loaded is in /info and in the metrics: the held sets by connection and state, the
// members, and the shared bindings.
func TestE2E_SnapshotSegmentsAreObservable(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(
		segHeaderYAML + "  - name: audience\n    connection: audiences\n")}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	bindings := infoOf(t, rig).SegmentBindings
	require.NotNil(t, bindings)
	assert.Equal(t, 1, bindings.Live)
	assert.Equal(t, []model.SegmentSnapshotInfo{{Connection: "audiences", NeverLoaded: 1}}, bindings.Snapshots)

	for _, want := range []struct {
		family, label, value string
		wantValue            float64
	}{
		{"semaphore_segment_snapshot_sets", "state", "never_loaded", 1},
		{"semaphore_segment_snapshot_sets", "state", "loaded", 0},
		{"semaphore_segment_snapshot_members", "", "", 0},
		{"semaphore_segment_bindings", "", "", 1},
	} {
		got, found := series(t, rig, want.family, want.label, want.value)
		assert.True(t, found, want.family+" "+want.value)
		assert.InDelta(t, want.wantValue, got, 0)
	}
}

func (f fixedStatus) Status() relaycore.Status { return *f.status }

// declaredFamilies describes the collectors: the names of the families, and the labels each family declares, to
// compare with the cell of its own row.
func declaredFamilies(t *testing.T) ([]string, map[string][]string) {
	t.Helper()

	var want []string

	declared := map[string][]string{}

	descs := make(chan *prometheus.Desc, 64)

	go func() {
		corehttp.NewSegmentCollector(fixedStatus{status: &relaycore.Status{}}).Describe(descs)
		segmentobs.New(segmentobs.Options{PerSegment: true}).Describe(descs)
		close(descs)
	}()

	for d := range descs {
		match := regexp.MustCompile(`fqName: "([a-z_]+)"`).FindStringSubmatch(d.String())
		require.Len(t, match, 2)
		want = append(want, match[1])

		if vl := regexp.MustCompile(`variableLabels: \{([^}]*)\}`).FindStringSubmatch(d.String()); len(vl) == 2 {
			for label := range strings.SplitSeq(vl[1], ",") {
				label = strings.TrimSpace(label)
				if label != "" {
					declared[match[1]] = append(declared[match[1]], label)
				}
			}
		}
	}

	return want, declared
}

// assertRowsDocumentLabels checks that the row of each family of the page documents every label that it declares.
func assertRowsDocumentLabels(t *testing.T, page string, declared map[string][]string) {
	t.Helper()

	for line := range strings.SplitSeq(page, "\n") {
		cells := strings.Split(line, "|")
		if len(cells) < 4 || !segmentFamily.MatchString(cells[1]) {
			continue
		}

		for _, m := range segmentFamily.FindAllStringSubmatch(cells[1], -1) {
			for _, label := range declared[m[1]] {
				assert.Contains(t, cells[2], "`"+label+"`", "the row of %s documents its label %s", m[1], label)
			}
		}
	}
}

// Every segment series of the code is in the table of the probes page with its labels, and the page lists none that the
// code does not export.
func TestDocs_SegmentMetricsMatchTheCode(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../docs/userguide/reference/probes.md")
	require.NoError(t, err)

	page := string(raw)

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(corehttp.NewSegmentCollector(fixedStatus{status: &relaycore.Status{}})))
	require.NoError(t, reg.Register(segmentobs.New(segmentobs.Options{PerSegment: true})))

	want, declared := declaredFamilies(t)

	var got []string

	for _, m := range segmentFamily.FindAllStringSubmatch(page, -1) {
		if !slices.Contains(got, m[1]) {
			got = append(got, m[1])
		}
	}

	slices.Sort(want)
	slices.Sort(got)
	assert.Equal(t, want, got)

	assertRowsDocumentLabels(t, page, declared)

	assert.NotEmpty(t, declared["semaphore_segment_breaker_transitions_total"], "the declared labels are read")
}

// The breaker gauge counts the segments in each unhealthy state of each connection.
func TestSegmentCollector_BreakerState(t *testing.T) {
	t.Parallel()

	src := fixedStatus{status: &relaycore.Status{Segments: relaycore.SegmentsStatus{
		Bindings: segmentruntime.BindingsStatus{Breakers: []segmentruntime.ConnectionBreakers{
			{Connection: "audiences", Open: 2, HalfOpen: 1},
			{Connection: "staff"},
		}},
	}}}

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(corehttp.NewSegmentCollector(src)))

	families, err := reg.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, fam := range families {
		if fam.GetName() != "semaphore_segment_breaker_state" {
			continue
		}

		for _, m := range fam.GetMetric() {
			got[m.GetLabel()[0].GetValue()+"/"+m.GetLabel()[1].GetValue()] = m.GetGauge().GetValue()
		}
	}

	assert.Equal(t, map[string]float64{
		"audiences/open": 2, "audiences/half_open": 1, "staff/open": 0, "staff/half_open": 0,
	}, got)
}

func TestSegmentMetricNames(t *testing.T) {
	t.Parallel()

	got := corehttp.SegmentMetricNames()
	assert.Contains(t, got, "semaphore_segment_unsupported_format")
	assert.Contains(t, got, "semaphore_segment_breaker_state")
	assert.Len(t, got, 10)
}
