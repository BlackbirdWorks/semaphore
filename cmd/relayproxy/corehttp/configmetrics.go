package corehttp

import (
	"strconv"

	prom "github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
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
	metricReaderRejections = "semaphore_config_reader_rejections_total"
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

// objectStates are the states of a source object, as /info reports them.
func objectStates() []string {
	return []string{
		string(flagruntime.ObjectOK), string(flagruntime.ObjectStale), string(flagruntime.ObjectMissing),
		string(flagruntime.ObjectPending), string(flagruntime.ObjectInvalid),
	}
}

// nanosPerSecond converts a Unix time in nanoseconds to seconds.
const nanosPerSecond = 1e9

// MetricNames are the metrics this collector exports.
func MetricNames() []string {
	return []string{
		metricGeneration, metricSnapshot, metricReloads, metricLastSuccess, metricAge, metricResources,
		metricResource, metricPending, metricRejected, metricPresent, metricObjects, metricObjectAge,
		metricSummaries, metricUnknownFields, metricReaderRejections, metricEncodedBytes, metricStateWaiting,
		metricStateIndexed, metricRefreshWaiting, metricCompiledQueries, metricParsedQueries, metricValidatedQueries,
		metricScheduledFlags, metricQueriesCompiled, metricQueriesParsed, metricRefused,
	}
}

// ConfigCollector exposes the status of a core: generations, reloads by outcome, staleness and the resources that
// are not ready. Series by resource name exist only for resources that are not ready (capped), the counts by state
// always exist, so the number of series follows the problems, not the flag sets, and never the flags: a scrape reads
// a summary that was made when the runtime was swapped, and evaluates no flag.
type ConfigCollector struct {
	src  StatusSource
	sums *summaries

	generation, snapshot, reloads, lastSuccess, age, counts, named, pending *prom.Desc
	rejected, present, objects, objectAge, summaries                        *prom.Desc
	unknownFields, readerRejections, encodedBytes                           *prom.Desc
	refused                                                                 *prom.Desc
	stateWaiting, stateIndexed, refreshWaiting                              *prom.Desc
	compiledQueries, parsedQueries, validatedQueries, scheduledFlags        *prom.Desc
	queriesCompiled, queriesParsed                                          *prom.Desc
}

var _ prom.Collector = (*ConfigCollector)(nil)

// NewConfigCollector returns the collector of the status of src.
func NewConfigCollector(src StatusSource) *ConfigCollector {
	desc := func(name, help string, labels ...string) *prom.Desc { return prom.NewDesc(name, help, labels, nil) }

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
			"Seconds since the control plane last confirmed the manifest.",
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
			"Unknown fields counted in control-plane documents by document kind (flagSets, flags, manifest, segments).",
			"kind"),
		readerRejections: desc(metricReaderRejections,
			"Manifests rejected by the manifest reader before reaching the engine, by closed reason.",
			"reason"),
		encodedBytes: desc(metricEncodedBytes, "Bytes held by the stored encodings of object and array variation "+
			"values in the running generation, each flags object counted once."),
		stateWaiting: desc(metricStateWaiting, "Snapshots of the manifest that wait for the engine before the cache "+
			"directory is written. A number that keeps growing means the engine stalls."),
		stateIndexed: desc(metricStateIndexed, "Objects visited to find the content the runtime holds, when the cache "+
			"directory is written: about one per object of the manifest and write."),
		refreshWaiting: desc(metricRefreshWaiting, "Refresh calls that wait for the next round of the manifest "+
			"reader. A number that keeps growing means the store answers slowly."),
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

// Describe implements [prom.Collector].
func (c *ConfigCollector) Describe(out chan<- *prom.Desc) {
	for _, desc := range []*prom.Desc{
		c.generation, c.snapshot, c.reloads, c.lastSuccess, c.age, c.counts, c.named, c.pending,
		c.rejected, c.present, c.objects, c.objectAge, c.summaries, c.unknownFields, c.readerRejections, c.encodedBytes,
		c.stateWaiting, c.stateIndexed, c.refreshWaiting, c.compiledQueries, c.parsedQueries, c.validatedQueries,
		c.scheduledFlags, c.queriesCompiled, c.queriesParsed, c.refused,
	} {
		out <- desc
	}
}

// Collect implements [prom.Collector].
func (c *ConfigCollector) Collect(out chan<- prom.Metric) {
	status := c.src.Status()
	gauge := func(d *prom.Desc, v float64, labels ...string) {
		out <- prom.MustNewConstMetric(d, prom.GaugeValue, v, labels...)
	}
	counter := func(d *prom.Desc, v float64, labels ...string) {
		out <- prom.MustNewConstMetric(d, prom.CounterValue, v, labels...)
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

	if sync := status.Source.Reader.LastSync; !sync.IsZero() {
		gauge(c.age, max(0, clock.Now().Sub(sync).Seconds()))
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
func (c *ConfigCollector) collectWork(out chan<- prom.Metric, limits []relaycore.RequestLimitStatus) {
	var work relaycore.WorkStats

	if source, ok := c.src.(WorkSource); ok {
		work = source.WorkStats()
	}

	eval := &work.Evaluation

	for _, item := range []struct {
		desc  *prom.Desc
		kind  prom.ValueType
		value float64
	}{
		{c.stateWaiting, prom.GaugeValue, float64(work.StateWriter.Waiting)},
		{c.stateIndexed, prom.CounterValue, float64(work.StateWriter.Indexed)},
		{c.refreshWaiting, prom.GaugeValue, float64(work.RefreshWaiting)},
		{c.compiledQueries, prom.GaugeValue, float64(eval.CompiledQueries)},
		{c.parsedQueries, prom.GaugeValue, float64(eval.ParsedQueries)},
		{c.validatedQueries, prom.GaugeValue, float64(eval.ValidatedQueries)},
		{c.scheduledFlags, prom.GaugeValue, float64(eval.ScheduledFlags)},
		{c.queriesCompiled, prom.CounterValue, float64(eval.QueriesCompiled)},
		{c.queriesParsed, prom.CounterValue, float64(eval.QueriesParsed)},
	} {
		out <- prom.MustNewConstMetric(item.desc, item.kind, item.value)
	}

	for _, limit := range limits {
		out <- prom.MustNewConstMetric(c.refused, prom.CounterValue, float64(limit.Refused), limit.Connection)
	}
}

func (c *ConfigCollector) collectReaderAndUnknown(
	out chan<- prom.Metric, status *relaycore.Status, sum *summary,
) {
	gauge := func(d *prom.Desc, v float64, labels ...string) {
		out <- prom.MustNewConstMetric(d, prom.GaugeValue, v, labels...)
	}
	counter := func(d *prom.Desc, v float64, labels ...string) {
		out <- prom.MustNewConstMetric(d, prom.CounterValue, v, labels...)
	}

	for _, kind := range []string{
		controlplane.KindFlagSets, controlplane.KindFlags, kindManifest, controlplane.KindSegments,
	} {
		count := sum.unknownFields[kind]
		if kind == kindManifest {
			count = status.Source.Reader.Manifest.UnknownFields
		}

		gauge(c.unknownFields, float64(count), kind)
	}

	byReason := make(map[string]uint64, len(status.Source.Reader.Rejections))
	for _, item := range status.Source.Reader.Rejections {
		byReason[item.Reason] = item.Count
	}

	for _, reason := range manifestreader.RejectionReasons() {
		counter(c.readerRejections, float64(byReason[reason]), reason)
	}
}

// collectRejected exports the rejected flags (the counter and the gauge of the ones present) and the objects by state.
func (c *ConfigCollector) collectRejected(out chan<- prom.Metric, reloads *relaycore.ReloadStats, sum *summary) {
	gauge := func(d *prom.Desc, v float64, labels ...string) {
		out <- prom.MustNewConstMetric(d, prom.GaugeValue, v, labels...)
	}

	for _, reason := range []string{relaycore.RejectedKept, relaycore.RejectedDropped} {
		out <- prom.MustNewConstMetric(c.rejected, prom.CounterValue, float64(reloads.FlagsRejected[reason]), reason)

		gauge(c.present, float64(sum.rejected[reason]), reason)
	}

	for _, state := range objectStates() {
		gauge(c.objects, float64(sum.objects[state]), state)
	}

	oldest := 0.0
	if !sum.oldestNotOK.IsZero() {
		oldest = max(0, clock.Now().Sub(sum.oldestNotOK).Seconds())
	}

	gauge(c.objectAge, oldest)
}
