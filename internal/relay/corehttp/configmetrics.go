package corehttp

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Metric names of the config v2 runtime ([MetricNames]).
const (
	metricGeneration       = "semaphore_config_generation"
	metricSnapshot         = "semaphore_config_snapshot"
	metricReloads          = "semaphore_config_reload_total"
	metricLastSuccess      = "semaphore_config_last_success_timestamp_seconds"
	metricAge              = "semaphore_config_age_seconds"
	metricResources        = "semaphore_resource_count"
	metricResource         = "semaphore_resource_status"
	metricPending          = "semaphore_config_pending_restart"
	metricRejected         = "semaphore_flag_rejected_total"
	metricPresent          = "semaphore_flags_rejected"
	metricObjects          = "semaphore_object_status"
	metricObjectAge        = "semaphore_object_oldest_unapplied_age_seconds"
	metricSummaries        = "semaphore_config_summaries_total"
	metricUnknownFields    = "semaphore_config_unknown_fields"
	metricEncodedBytes     = "semaphore_config_encoded_bytes"
	metricStateWaiting     = "semaphore_config_state_snapshots_waiting"
	metricStateIndexed     = "semaphore_config_state_objects_indexed_total"
	metricRefreshWaiting   = "semaphore_config_refresh_waiting"
	metricCompiledQueries  = "semaphore_flag_compiled_queries"
	metricParsedQueries    = "semaphore_flag_parsed_queries"
	metricValidatedQueries = "semaphore_flag_validated_queries"
	metricScheduledFlags   = "semaphore_flag_scheduled_flags"
	metricQueriesCompiled  = "semaphore_flag_queries_compiled_total"
	metricQueriesParsed    = "semaphore_flag_queries_parsed_total"
	metricRefused          = "semaphore_connection_requests_refused_total"
)

// maxNamedResources caps the series of semaphore_resource_status: one per resource that is not ready, the first
// ones by name. The counts in semaphore_resource_count are never capped.
const maxNamedResources = 100

// nanosPerSecond converts a Unix time in nanoseconds to seconds.
const nanosPerSecond = 1e9

var _ prometheus.Collector = (*ConfigCollector)(nil)

// ConfigCollector exposes the status of a core: generations, reloads by outcome, staleness and the resources that
// are not ready. Series by resource name exist only for resources that are not ready (capped), the counts by state
// always exist, so the number of series follows the problems, not the flag sets, and never the flags: a scrape reads
// a summary that was made when the runtime was swapped, and evaluates no flag.
type ConfigCollector struct {
	src  StatusSource
	sums *summaries

	generation, snapshot, reloads, lastSuccess, age, counts, named, pending *prometheus.Desc
	rejected, present, objects, objectAge, summaries                        *prometheus.Desc
	unknownFields, encodedBytes                                             *prometheus.Desc
	refused                                                                 *prometheus.Desc
	stateWaiting, stateIndexed, refreshWaiting                              *prometheus.Desc
	compiledQueries, parsedQueries, validatedQueries, scheduledFlags        *prometheus.Desc
	queriesCompiled, queriesParsed                                          *prometheus.Desc
}

// objectStates are the states of a source object, as /info reports them.
func objectStates() []string {
	return []string{
		string(flagruntime.ObjectOK), string(flagruntime.ObjectStale), string(flagruntime.ObjectMissing),
		string(flagruntime.ObjectPending), string(flagruntime.ObjectInvalid),
	}
}

// MetricNames are the metrics this collector exports.
func MetricNames() []string {
	return []string{
		metricGeneration, metricSnapshot, metricReloads, metricLastSuccess, metricAge, metricResources,
		metricResource, metricPending, metricRejected, metricPresent, metricObjects, metricObjectAge,
		metricSummaries, metricUnknownFields, metricEncodedBytes, metricStateWaiting,
		metricStateIndexed, metricRefreshWaiting, metricCompiledQueries, metricParsedQueries, metricValidatedQueries,
		metricScheduledFlags, metricQueriesCompiled, metricQueriesParsed, metricRefused,
	}
}

// NewConfigCollector returns the collector of the status of src.
func NewConfigCollector(src StatusSource) *ConfigCollector {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(name, help, labels, nil)
	}

	return &ConfigCollector{
		src:  src,
		sums: &summaries{},
		generation: desc(metricGeneration, "Config generation by layer: applied (served) and received (handed to the "+
			"engine).", "layer"),
		snapshot:    desc(metricSnapshot, "Local counter of the swaps of the runtime."),
		reloads:     desc(metricReloads, "Reconcile rounds by result: applied, rejected, ignored.", "result"),
		lastSuccess: desc(metricLastSuccess, "Unix time of the last applied round; 0 when none."),
		age: desc(
			metricAge,
			"Seconds since the last pass over the flag set files ended.",
		),
		counts: desc(
			metricResources,
			"Resources by kind (flagset, object, dynamicSegment, unresolvedSegment) and state.",
			"kind",
			"state",
		),
		named: desc(metricResource, "1 for a resource that is not ready, by kind and name; at most "+
			strconv.Itoa(maxNamedResources)+" per kind.", "kind", "name", "state"),
		pending: desc(metricPending, "Settings that changed in the bootstrap file and need a restart."),
		rejected: desc(
			metricRejected,
			"Flags rejected at load, by what became of them: kept (the last valid definition "+
				"keeps serving) or dropped (none to fall back on). Counted once per rejected flag, in the applied "+
				"generation that brought the rejection.",
			"reason",
		),
		present: desc(metricPresent, "Rejected flags present in the running generation, by what became of them: kept "+
			"or dropped. Unlike the counter, it falls when the rejection is fixed.", "reason"),
		objects: desc(metricObjects, "Source objects by state: ok, stale, missing, pending, invalid.", "state"),
		objectAge: desc(metricObjectAge, "Seconds since the oldest object that is not ok left that state; 0 when "+
			"every object is ok."),
		summaries: desc(metricSummaries, "Status summaries built for the probes and the metrics: one per swapped "+
			"runtime that a reader met, never one per scrape."),
		unknownFields: desc(metricUnknownFields,
			"Unknown fields counted in flag files and segments files by kind (flags, segments).",
			"kind"),
		encodedBytes: desc(metricEncodedBytes, "Bytes held by the stored encodings of object and array variation "+
			"values in the running generation, each flags object counted once."),
		stateWaiting: desc(metricStateWaiting, "Snapshots of the flag data that wait for the engine before the cache "+
			"directory is written. A number that keeps growing means the engine stalls."),
		stateIndexed: desc(metricStateIndexed, "Objects visited to find the content the runtime holds, when the cache "+
			"directory is written: about one per file and write."),
		refreshWaiting: desc(metricRefreshWaiting, "Refresh calls that wait for the next pass of the "+
			"change source. A number that keeps growing means the store answers slowly."),
		compiledQueries: desc(metricCompiledQueries, "Query texts whose compiled form is kept for rules that were not "+
			"validated, over all flag sets. The relay validates what it loads: expect zero."),
		parsedQueries: desc(metricParsedQueries, "Parsed nikunjy queries kept for the loaded flags, over all flag "+
			"sets. The texts of flags that a reload dropped are released."),
		validatedQueries: desc(
			metricValidatedQueries,
			"Query texts whose compiled form is kept for the validated flags, "+
				"over all flag sets. The texts of flags that a reload dropped are released.",
		),
		scheduledFlags: desc(metricScheduledFlags, "Flags with a scheduled rollout whose flag at a step is kept, over "+
			"all flag sets."),
		queriesCompiled: desc(metricQueriesCompiled, "Times a query text was compiled since the relay started: once "+
			"per text, whatever the number of flags and evaluations that use it."),
		queriesParsed: desc(metricQueriesParsed, "Times a nikunjy query text was parsed since the relay started."),
		refused: desc(metricRefused, "Requests of a connection that were not made because its maxRequestsPerSecond "+
			"was reached, by connection.", "connection"),
	}
}

// NewConfigCollectorSharing returns the collector of the status of src that shares the summaries of the readiness: a
// runtime is summarised once for the metrics and the probes, not once for each.
func NewConfigCollectorSharing(src StatusSource, ready *Readiness) *ConfigCollector {
	col := NewConfigCollector(src)
	col.sums = ready.sums

	return col
}

// Describe implements [prometheus.Collector].
func (c *ConfigCollector) Describe(out chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{
		c.generation, c.snapshot, c.reloads, c.lastSuccess, c.age, c.counts, c.named, c.pending,
		c.rejected, c.present, c.objects, c.objectAge, c.summaries, c.unknownFields, c.encodedBytes,
		c.stateWaiting, c.stateIndexed, c.refreshWaiting, c.compiledQueries, c.parsedQueries, c.validatedQueries,
		c.scheduledFlags, c.queriesCompiled, c.queriesParsed, c.refused,
	} {
		out <- desc
	}
}

// Collect implements [prometheus.Collector].
func (c *ConfigCollector) Collect(out chan<- prometheus.Metric) {
	status := c.src.Status()
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	counter := func(d *prometheus.Desc, v float64, labels ...string) {
		out <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, labels...)
	}

	current := status.Source.Runtime
	sum := c.sums.of(current)

	var applied, snapshot, pending float64
	if current != nil {
		applied, snapshot, pending = float64(current.Generation), float64(current.Snapshot),
			float64(len(current.PendingRestart))
	}

	gauge(c.generation, applied, "applied")
	gauge(c.generation, float64(status.Source.LastGeneration), "received")
	gauge(c.snapshot, snapshot)
	counter(c.reloads, float64(status.Reloads.Applied), string(flagruntime.OutcomeApplied))
	counter(c.reloads, float64(status.Reloads.Rejected), string(flagruntime.OutcomeRejected))
	counter(c.reloads, float64(status.Reloads.Ignored), string(flagruntime.OutcomeIgnored))

	last := 0.0
	if !status.Reloads.LastSuccess.IsZero() {
		last = float64(status.Reloads.LastSuccess.UnixNano()) / nanosPerSecond
	}

	gauge(c.lastSuccess, last)

	if sync := status.FlagSources.Source.LastPass; !sync.IsZero() {
		gauge(c.age, ageSeconds(status.FlagSources.Source.LastPassAt, sync))
	}

	gauge(c.pending, pending)
	gauge(c.encodedBytes, float64(sum.encodedBytes))
	counter(c.summaries, float64(c.sums.computed.Load()))

	c.collectWork(out, status.RequestLimits)

	c.collectRejected(out, &status.Reloads, sum)
	c.collectReaderAndUnknown(out, &status, sum)

	for _, state := range []string{resourceReady, resourceDegraded, resourcePending} {
		gauge(c.counts, float64(sum.flagSets[state]), kindFlagSet, state)
	}

	for _, state := range objectStates() {
		gauge(c.counts, float64(sum.objects[state]), kindObject, state)
	}

	for _, state := range []string{stateValid, stateRejected} {
		gauge(c.counts, float64(sum.dynamic[state]), kindDynamicSegment, state)
	}

	gauge(c.counts, float64(sum.dynamic[stateUnresolved]), kindUnresolvedSegment, stateUnresolved)

	for _, bad := range sum.badSets[:min(len(sum.badSets), maxNamedResources)] {
		gauge(c.named, 1, kindFlagSet, bad.name, bad.state)
	}

	for _, bad := range sum.badObject[:min(len(sum.badObject), maxNamedResources)] {
		gauge(c.named, 1, kindObject, bad.name, bad.state)
	}
}

// collectWork exports the work the relay does besides serving: the state writer, the refresh calls that wait, the
// caches of the evaluation service and the requests the limits of the connections refused. They are read at scrape
// time and take no part in an evaluation.
func (c *ConfigCollector) collectWork(out chan<- prometheus.Metric, limits []relaycore.RequestLimitStatus) {
	work := c.src.WorkStats()

	eval := &work.Evaluation

	for _, item := range []struct {
		desc  *prometheus.Desc
		kind  prometheus.ValueType
		value float64
	}{
		{c.stateWaiting, prometheus.GaugeValue, float64(work.StateWriter.Waiting)},
		{c.stateIndexed, prometheus.CounterValue, float64(work.StateWriter.Indexed)},
		{c.refreshWaiting, prometheus.GaugeValue, float64(work.RefreshWaiting)},
		{c.compiledQueries, prometheus.GaugeValue, float64(eval.CompiledQueries)},
		{c.parsedQueries, prometheus.GaugeValue, float64(eval.ParsedQueries)},
		{c.validatedQueries, prometheus.GaugeValue, float64(eval.ValidatedQueries)},
		{c.scheduledFlags, prometheus.GaugeValue, float64(eval.ScheduledFlags)},
		{c.queriesCompiled, prometheus.CounterValue, float64(eval.QueriesCompiled)},
		{c.queriesParsed, prometheus.CounterValue, float64(eval.QueriesParsed)},
	} {
		out <- prometheus.MustNewConstMetric(item.desc, item.kind, item.value)
	}

	for _, limit := range limits {
		out <- prometheus.MustNewConstMetric(c.refused, prometheus.CounterValue, float64(limit.Refused), limit.Connection)
	}
}

func (c *ConfigCollector) collectReaderAndUnknown(
	out chan<- prometheus.Metric, _ *relaycore.Status, sum *summary,
) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	for _, kind := range []string{flagspec.KindFlags, flagspec.KindSegments} {
		gauge(c.unknownFields, float64(sum.unknownFields[kind]), kind)
	}
}

// collectRejected exports the rejected flags (the counter and the gauge of the ones present) and the objects by state.
func (c *ConfigCollector) collectRejected(out chan<- prometheus.Metric, reloads *relaycore.ReloadStats, sum *summary) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}

	for _, reason := range []string{relaycore.RejectedKept, relaycore.RejectedDropped} {
		out <- prometheus.MustNewConstMetric(
			c.rejected,
			prometheus.CounterValue,
			float64(reloads.FlagsRejected[reason]),
			reason,
		)

		gauge(c.present, float64(sum.rejected[reason]), reason)
	}

	for _, state := range objectStates() {
		gauge(c.objects, float64(sum.objects[state]), state)
	}

	oldest := 0.0

	if !sum.oldestNotOK.IsZero() {
		oldest = ageSeconds(sum.oldestNotOKAt, sum.oldestNotOK)
	}

	gauge(c.objectAge, oldest)
}

// ageSeconds is the age of a state that the status publishes as a date: the elapsed time since its mark, which a step
// of the system clock does not change. A status that carries no mark (one a test wrote by hand) falls back to the
// difference of its date and the current date, never negative.
func ageSeconds(mark clock.Mark, date time.Time) float64 {
	if mark.IsZero() {
		today := clock.Now()

		return max(0, today.Sub(date).Seconds())
	}

	return clock.Since(mark).Seconds()
}
