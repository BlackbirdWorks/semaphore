package segmentobs

import (
	"maps"
	"slices"

	prom "github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// The series of the observers.
const (
	MetricLookups  = "semaphore_segment_lookups_total"
	MetricDuration = "semaphore_segment_lookup_duration_seconds"
	MetricUnknown  = "semaphore_segment_unknown_total"
	MetricNamed    = "semaphore_segment_named_lookups_total"
	MetricNamedUnk = "semaphore_segment_named_unknown_total"
	MetricOverflow = "semaphore_segment_named_overflow_total"

	MetricReconnects = "semaphore_segment_reconnects_total"

	MetricDAXRequests    = "semaphore_segment_dax_requests_total"
	MetricDAXFailures    = "semaphore_segment_dax_failures_total"
	MetricDAXWindowReads = "semaphore_segment_dax_bypassed_lookups_total"
)

const (
	labelConnection = "connection"
	labelResult     = "result"
)

var _ prom.Collector = (*Observers)(nil)

type descs struct {
	lookups, duration, unknown, named, namedUnk, overflow *prom.Desc
	daxRequests, daxFailures, daxWindowReads              *prom.Desc
	reconnects                                            *prom.Desc
}

func newDescs() descs {
	return descs{
		lookups: prom.NewDesc(MetricLookups,
			"Segment membership lookups by connection and how the resolver answered them (hit, miss and coalesced "+
				"are the cache outcomes).", []string{labelConnection, labelResult}, nil),
		duration: prom.NewDesc(MetricDuration,
			"Duration of the calls of the resolvers of a connection (one call is one batch of lookups).",
			[]string{labelConnection}, nil),
		unknown: prom.NewDesc(MetricUnknown,
			"Lookups that stayed unknown by connection and reason (store, circuit_open, waiting, not_loaded, "+
				"oversized, invalid, unanswered, overdue, timeout).", []string{labelConnection, "reason"}, nil),
		named: prom.NewDesc(MetricNamed,
			"Segment lookups by segment name (opt-in, capped; names beyond the cap are in segment=\"other\").",
			[]string{"segment", "result"}, nil),
		namedUnk: prom.NewDesc(MetricNamedUnk,
			"Lookups that stayed unknown by segment name and reason (opt-in, capped).",
			[]string{"segment", "reason"}, nil),
		overflow: prom.NewDesc(MetricOverflow,
			"Observations of segments beyond the cap of names, counted in segment=\"other\".", nil, nil),
		reconnects: prom.NewDesc(MetricReconnects,
			"Background reconnects of a connection to its store by result (started, succeeded, failed): a connection "+
				"that was lost and that the lookups could not open under their own timeout is opened again off the "+
				"request path.", []string{labelConnection, labelResult}, nil),
		daxRequests: prom.NewDesc(MetricDAXRequests,
			"Requests sent to the DAX cluster of a DynamoDB connection.", []string{labelConnection}, nil),
		daxFailures: prom.NewDesc(MetricDAXFailures,
			"Failed calls to the DAX cluster of a DynamoDB connection by class (timeout, unavailable, server, "+
				"protocol).", []string{labelConnection, "class"}, nil),
		daxWindowReads: prom.NewDesc(MetricDAXWindowReads,
			"Lookups of a DynamoDB connection with DAX that read the table instead, because the version of their "+
				"segment changed lately.", []string{labelConnection}, nil),
	}
}

// Describe implements [prom.Collector].
func (o *Observers) Describe(out chan<- *prom.Desc) {
	desc := newDescs()
	out <- desc.lookups

	out <- desc.duration

	out <- desc.unknown

	out <- desc.reconnects

	out <- desc.daxRequests

	out <- desc.daxFailures

	out <- desc.daxWindowReads

	if o.named != nil {
		out <- desc.named

		out <- desc.namedUnk

		out <- desc.overflow
	}
}

// Collect implements [prom.Collector].
func (o *Observers) Collect(out chan<- prom.Metric) {
	desc := newDescs()
	counter := func(d *prom.Desc, v uint64, labels ...string) {
		out <- prom.MustNewConstMetric(d, prom.CounterValue, float64(v), labels...)
	}

	for _, read := range o.snapshot() {
		counter(desc.lookups, read.stats.Hits, read.name, "hit")
		counter(desc.lookups, read.stats.Misses, read.name, "miss")
		counter(desc.lookups, read.stats.Coalesced, read.name, "coalesced")
		counter(desc.lookups, read.stats.ShortCircuited, read.name, "short_circuited")
		counter(desc.lookups, read.stats.Unknown, read.name, "unknown")

		for i, n := range read.dist.Reasons {
			counter(desc.unknown, n, read.name, resolver.Reason(i).String())
		}

		sendHistogram(out, desc.duration, read)
	}

	o.collectAccelerators(out, &desc)
	o.collectReconnects(out, &desc)

	if o.named == nil {
		return
	}

	for name, series := range o.named.snapshot() {
		counter(desc.named, series.results[namedHit].Load(), name, "hit")
		counter(desc.named, series.results[namedMiss].Load(), name, "miss")
		counter(desc.named, series.results[namedCoalesced].Load(), name, "coalesced")
		counter(desc.named, series.results[namedUnknown].Load(), name, "unknown")

		for i := range series.reasons {
			counter(desc.namedUnk, series.reasons[i].Load(), name, resolver.Reason(i).String())
		}
	}

	counter(desc.overflow, o.named.overflow.Load())
}

// sendHistogram sends the buckets of a connection as a cumulative Prometheus histogram.
func sendHistogram(out chan<- prom.Metric, desc *prom.Desc, read *reading) {
	bounds := resolver.DurationBounds()
	buckets := make(map[float64]uint64, len(bounds))

	var count uint64

	for i, n := range read.dist.DurationBuckets {
		count += n
		if i < len(bounds) {
			buckets[bounds[i].Seconds()] = count
		}
	}

	out <- prom.MustNewConstHistogram(desc, count, read.stats.Duration.Seconds(), buckets, read.name)
}

// collectAccelerators sends the series of the DAX clients, for the connections that have one.
func (o *Observers) collectAccelerators(out chan<- prom.Metric, desc *descs) {
	read := o.accelerators.Load()
	if read == nil {
		return
	}

	statuses := (*read)()

	for _, name := range slices.Sorted(maps.Keys(statuses)) {
		status := statuses[name]

		out <- prom.MustNewConstMetric(desc.daxRequests, prom.CounterValue, float64(status.Requests), name)

		out <- prom.MustNewConstMetric(desc.daxWindowReads, prom.CounterValue, float64(status.Bypassed), name)

		for _, class := range slices.Sorted(maps.Keys(status.Failures)) {
			out <- prom.MustNewConstMetric(
				desc.daxFailures, prom.CounterValue, float64(status.Failures[class]), name, class)
		}
	}
}

// collectReconnects sends the counts of the background reconnects, for the connections that reopen a lost connection.
func (o *Observers) collectReconnects(out chan<- prom.Metric, desc *descs) {
	read := o.reconnects.Load()
	if read == nil {
		return
	}

	counts := (*read)()

	for _, name := range slices.Sorted(maps.Keys(counts)) {
		count := counts[name]

		out <- prom.MustNewConstMetric(desc.reconnects, prom.CounterValue, float64(count.Started), name, "started")

		out <- prom.MustNewConstMetric(desc.reconnects, prom.CounterValue, float64(count.Succeeded), name, "succeeded")

		out <- prom.MustNewConstMetric(desc.reconnects, prom.CounterValue, float64(count.Failed), name, "failed")
	}
}
