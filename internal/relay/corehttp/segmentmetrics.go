package corehttp

import (
	"github.com/prometheus/client_golang/prometheus"
)

// The series of the dynamic segments. Labels are the connection (a name of the bootstrap file, a handful), the kind of
// result and the status: never a flag set, a segment or an identifier.
const (
	metricSegmentCalls    = "semaphore_segment_store_calls_total"
	metricSegmentFailed   = "semaphore_segment_store_failed_calls_total"
	metricSegmentBreaker  = "semaphore_segment_breaker_transitions_total"
	metricSegmentStore    = "semaphore_segment_store_state"
	metricSegmentDynamic  = "semaphore_segment_dynamic"
	metricSegmentSets     = "semaphore_segment_snapshot_sets"
	metricSegmentMembers  = "semaphore_segment_snapshot_members"
	metricSegmentBinding  = "semaphore_segment_bindings"
	metricSegmentBrkState = "semaphore_segment_breaker_state"
	metricSegmentBadFmt   = "semaphore_segment_unsupported_format"
	statusHealthy         = "healthy"
	statusStoreError      = "store_error"
	storeStateConnected   = "connected"
	storeStateConnecting  = "connecting"
	storeStateError       = "error"
	storeStateIdle        = "idle"
	storeStateClosed      = "closed"
	transitionOpen        = "open"
	transitionHalfOpen    = "half_open"
	transitionClosed      = "closed"
)

var _ prometheus.Collector = (*SegmentCollector)(nil)

// SegmentCollector exposes the dynamic segments: what the resolvers did, the state of each store and the served
// segments by health. A scrape reads the status; it calls no store and evaluates no flag.
type SegmentCollector struct {
	src StatusSource

	calls, failed, breaker, stores, dynamic, sets, members, bindings, breakerState, unsupportedFormat *prometheus.Desc
}

// SegmentMetricNames lists the series of the dynamic segments that the relay exports besides the lookup series of
// segmentobs (the docs test checks that the pages only quote names that exist).
func SegmentMetricNames() []string {
	return []string{
		metricSegmentCalls, metricSegmentFailed, metricSegmentBreaker, metricSegmentStore, metricSegmentDynamic,
		metricSegmentSets, metricSegmentMembers, metricSegmentBinding, metricSegmentBrkState, metricSegmentBadFmt,
	}
}

// NewSegmentCollector returns the collector of the dynamic segments of src.
func NewSegmentCollector(src StatusSource) *SegmentCollector {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(name, help, labels, nil)
	}

	return &SegmentCollector{
		src: src,
		calls: desc(
			metricSegmentCalls,
			"Calls of the resolvers to the stores: a lookup that the cache answers makes none.",
		),
		failed:  desc(metricSegmentFailed, "Calls of the resolvers to the stores whose caller got an error."),
		breaker: desc(metricSegmentBreaker, "Transitions of the circuit breakers of the segments.", "to"),
		stores:  desc(metricSegmentStore, "1 for the state of each segment store connection.", "connection", "state"),
		dynamic: desc(metricSegmentDynamic, "Served dynamic segments by status.", "status"),
		sets: desc(
			metricSegmentSets,
			"Held sets of the snapshot mode by connection and state (loaded, stale, missing, "+
				"never_loaded).",
			"connection",
			"state",
		),
		members: desc(
			metricSegmentMembers,
			"Members held by the sets of the snapshot mode, all connections together.",
		),
		breakerState: desc(
			metricSegmentBrkState,
			"Segments whose circuit breaker is in the state (open, half_open) now, by connection; closed is the rest.",
			"connection",
			"state",
		),
		bindings: desc(metricSegmentBinding, "Shared bindings of dynamic segments that the served runtime uses."),
		unsupportedFormat: desc(
			metricSegmentBadFmt,
			"Segments whose metadata format the relay does not support, by connection.",
			"connection",
		),
	}
}

// Describe implements [prometheus.Collector].
func (c *SegmentCollector) Describe(out chan<- *prometheus.Desc) {
	all := []*prometheus.Desc{
		c.calls,
		c.failed,
		c.breaker,
		c.stores,
		c.dynamic,
		c.sets,
		c.members,
		c.bindings,
		c.breakerState,
		c.unsupportedFormat,
	}

	for _, d := range all {
		out <- d
	}
}

// Collect implements [prometheus.Collector].
func (c *SegmentCollector) Collect(out chan<- prometheus.Metric) {
	status := c.src.Status().Segments
	stats := status.Resolver

	counter := func(d *prometheus.Desc, v uint64, labels ...string) {
		out <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), labels...)
	}

	counter(c.calls, stats.StoreCalls)
	counter(c.failed, stats.StoreFailed)
	counter(c.breaker, stats.BreakerOpened, transitionOpen)
	counter(c.breaker, stats.BreakerHalfOpened, transitionHalfOpen)
	counter(c.breaker, stats.BreakerClosed, transitionClosed)

	for _, store := range status.Stores {
		states := []string{storeStateIdle, storeStateConnecting, storeStateConnected, storeStateError, storeStateClosed}

		for _, state := range states {
			value := 0.0
			if store.State == state {
				value = 1
			}

			out <- prometheus.MustNewConstMetric(c.stores, prometheus.GaugeValue, value, store.Name, state)
		}
	}

	var healthy, failing int
	for _, set := range status.Sets {
		healthy += set.Healthy
		failing += set.StoreError
	}

	out <- prometheus.MustNewConstMetric(c.dynamic, prometheus.GaugeValue, float64(healthy), statusHealthy)

	out <- prometheus.MustNewConstMetric(c.dynamic, prometheus.GaugeValue, float64(failing), statusStoreError)

	for _, counts := range status.Bindings.Breakers {
		gauge := func(state string, n int) {
			out <- prometheus.MustNewConstMetric(c.breakerState, prometheus.GaugeValue, float64(n), counts.Connection, state)
		}

		gauge(transitionOpen, counts.Open)
		gauge(transitionHalfOpen, counts.HalfOpen)
	}

	var members int

	for _, conn := range status.Bindings.Connections {
		members += conn.Members

		for state, n := range map[string]int{
			"loaded": conn.Loaded, "stale": conn.Stale, "missing": conn.Missing, "never_loaded": conn.NeverLoaded,
		} {
			out <- prometheus.MustNewConstMetric(c.sets, prometheus.GaugeValue, float64(n), conn.Connection, state)
		}
	}

	for _, counts := range status.Bindings.UnsupportedFormat {
		out <- prometheus.MustNewConstMetric(
			c.unsupportedFormat, prometheus.GaugeValue, float64(counts.Unsupported), counts.Connection,
		)
	}

	out <- prometheus.MustNewConstMetric(c.members, prometheus.GaugeValue, float64(members))

	out <- prometheus.MustNewConstMetric(c.bindings, prometheus.GaugeValue, float64(status.Bindings.Live))
}
