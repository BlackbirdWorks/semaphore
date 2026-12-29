package metric

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	versioncollector "github.com/prometheus/client_golang/prometheus/collectors/version"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

const (
	// metricsPerFamily is the expected number of metric families produced for a family (the legacy aliases).
	metricsPerFamily = 2
)

const (
	flagNameLabel = "flag_name"
	outcomeLabel  = "outcome"
)

// Outcomes of a call to the validate flags endpoint.
const (
	// ValidateFlagsOutcomeValid is used when all the flags of the file are valid.
	ValidateFlagsOutcomeValid = "valid"
	// ValidateFlagsOutcomeInvalid is used when at least one flag of the file is invalid.
	ValidateFlagsOutcomeInvalid = "invalid"
	// ValidateFlagsOutcomeError is used when the file could not be validated (bad content type, too large, unparseable).
	ValidateFlagsOutcomeError = "error"
)

// FlagNotFoundLabelValue is the value of the flag_name label used for the evaluation of flags that do not exist.
const FlagNotFoundLabelValue = "FLAG_NOT_FOUND"

const (
	// SubSystem is the name of the prefix we are using for all the metrics.
	SubSystem = "semaphore"
	// LegacySubSystem is the prefix GO Feature Flag used for the same metrics. The series are only
	// exposed under it when the configuration asks for it (exposeLegacyMetrics), see Metrics.Gatherer.
	LegacySubSystem = "gofeatureflag"
)

// MetricsOpts holds the options used to create the metrics.
type MetricsOpts struct {
	// Version is the version that semaphore_build_info reports (the one of the binary, set at build
	// time, when empty).
	Version string
	// enables per-flag metrics for bulk evaluation endpoints
	EnableBulkMetricFlagNames bool
	// DisableInProcessEvaluation leaves out the series of the data collector and of the flag configuration, for a
	// relay that does not serve those routes.
	DisableInProcessEvaluation bool //exhaustruct:optional // most callers serve every route
}

// Metrics is a struct containing all custom prometheus metrics.
type Metrics struct {
	// series are the flags that the flag set generations hold, see [FlagSeries].
	series                   seriesTable
	flagNotFoundCounter      atomic.Pointer[prometheus.Counter]
	flagConfigurationCounter prometheus.Counter
	flagUpdateCounter        prometheus.Counter
	getManifestCounter       prometheus.Counter
	tlsReloadFailureCounter  prometheus.Counter
	tlsCertExpiry            *prometheus.GaugeVec
	httpPanics               *prometheus.CounterVec
	requestLoggers           *logging.Stats
	allFlagCounter           prometheus.Counter
	bulkNotModifiedCounter   prometheus.Counter
	flagDeleteCounter        prometheus.Counter
	collectEvalDataCounter   prometheus.Counter
	flagChange               prometheus.Counter
	flagCreateCounter        prometheus.Counter
	forceRefreshCounter      prometheus.Counter
	typedMetadataCounter     prometheus.Counter
	Registry                 *prometheus.Registry
	allFlagCounterWithFlag   prometheus.CounterVec
	validateFlagsCounterVec  prometheus.CounterVec
	flagUpdateCounterVec     prometheus.CounterVec
	flagDeleteCounterVec     prometheus.CounterVec
	flagCreateCounterVec     prometheus.CounterVec
	flagEvaluationCounter    prometheus.CounterVec
	opts                     MetricsOpts
}

type metricCounters struct {
	allFlagCounter           prometheus.Counter
	bulkNotModifiedCounter   prometheus.Counter
	collectEvalDataCounter   prometheus.Counter
	flagChange               prometheus.Counter
	flagCreateCounter        prometheus.Counter
	flagDeleteCounter        prometheus.Counter
	flagUpdateCounter        prometheus.Counter
	forceRefreshCounter      prometheus.Counter
	typedMetadataCounter     prometheus.Counter
	flagConfigurationCounter prometheus.Counter
	getManifestCounter       prometheus.Counter
	tlsReloadFailureCounter  prometheus.Counter
}

type metricCounterVecs struct {
	flagEvaluationCounter   *prometheus.CounterVec
	allFlagCounterWithFlag  *prometheus.CounterVec
	flagUpdateCounterVec    *prometheus.CounterVec
	flagDeleteCounterVec    *prometheus.CounterVec
	flagCreateCounterVec    *prometheus.CounterVec
	validateFlagsCounterVec *prometheus.CounterVec
	tlsCertExpiry           *prometheus.GaugeVec
	httpPanics              *prometheus.CounterVec
}

// MetricsGatherer gathers the source once and, when exposeLegacy is enabled, serves its families with, next to
// each family of the SubSystem, a copy named with the LegacySubSystem prefix. Both names carry the values of the
// same collection.
type MetricsGatherer struct {
	source       prometheus.Gatherer
	exposeLegacy bool
}

func newMetricCounters() metricCounters {
	return metricCounters{
		// counts the number of call to the all flag endpoint
		allFlagCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "all_flag_evaluations_total",
			Help:      "Counter events for number of all flags requests.",
			Subsystem: SubSystem,
		}),
		// counts the bulk requests that were answered 304 without evaluating a flag
		bulkNotModifiedCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "all_flag_not_modified_total",
			Help:      "Counter of the bulk requests answered 304 from the remembered tag, with no flag evaluated.",
			Subsystem: SubSystem,
		}),
		// counts the number of tracking events collected through the API
		collectEvalDataCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "collect_eval_data_total",
			Help:      "Counter events for data collector.",
			Subsystem: SubSystem,
		}),
		// counts the number of flag changes (create, update, delete) from your configuration
		flagChange: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "flag_changes_total",
			Help:      "Counter that counts the number of flag changes.",
			Subsystem: SubSystem,
		}),
		// counts the number of new flag created from your configuration
		flagCreateCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "flag_create_total",
			Help:      "Counter that counts the number of flag created.",
			Subsystem: SubSystem,
		}),
		// counts the number of flag deleted from your configuration
		flagDeleteCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "flag_delete_total",
			Help:      "Counter that counts the number of flag deleted.",
			Subsystem: SubSystem,
		}),
		// counts the number of flag updated from your configuration
		flagUpdateCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "flag_update_total",
			Help:      "Counter that counts the number of flag updated.",
			Subsystem: SubSystem,
		}),
		// counts the number of flag updated from your configuration
		forceRefreshCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "force_refresh_total",
			Help:      "Counter that counts the number of force refresh.",
			Subsystem: SubSystem,
		}),
		// counts the OFREP single answers whose metadata was sent from typed fields
		typedMetadataCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ofrep_typed_metadata_answers_total",
			Help: "Counter of the OFREP single answers whose metadata is sent from typed fields " +
				"(a flag with no metadata of its own) and not from a map.",
			Subsystem: SubSystem,
		}),
		// counts the number of call to the flag configuration endpoint
		flagConfigurationCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "flag_configuration_total",
			Help:      "Counter events for number of configuration api requests.",
			Subsystem: SubSystem,
		}),
		// counts the TLS certificate reloads that failed
		tlsReloadFailureCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "tls_certificate_reload_failures_total",
			Help:      "Counter of the reloads of a listener certificate that failed, the last good one stays in use.",
			Subsystem: SubSystem,
		}),
		// counts the number of calls to the manifest endpoint
		getManifestCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Name:      "get_manifest_total",
			Help:      "Counter events for number of getManifest api requests.",
			Subsystem: SubSystem,
		}),
	}
}

func newMetricCounterVecs() metricCounterVecs {
	return metricCounterVecs{
		// the end of the certificate each TLS listener serves
		tlsCertExpiry: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:      "tls_certificate_expiry_timestamp_seconds",
			Help:      "End of the validity of the certificate a TLS listener serves, in Unix seconds.",
			Subsystem: SubSystem,
		}, []string{labelListener}),
		// the panics of a request that the relay recovered, by listener
		httpPanics: newHTTPPanics(),
		// counts the number of flag evaluations
		flagEvaluationCounter: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:      "flag_evaluations_total",
			Help:      "Counter events for number of flag evaluation.",
			Subsystem: SubSystem,
		}, []string{flagNameLabel}),
		// counts the number of bulk evaluations along with flag
		allFlagCounterWithFlag: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:      "all_flags_evaluations_with_flag_total",
			Help:      "Counter events for all flags bulk evaluations with individual flag names",
			Subsystem: SubSystem,
		}, []string{flagNameLabel}),
		// counts the number of update per flag
		flagUpdateCounterVec: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:      "flag_update_by_flag_total",
			Help:      "Counter events for number of update per flag.",
			Subsystem: SubSystem,
		}, []string{flagNameLabel}),
		// counts the number of delete per flag
		flagDeleteCounterVec: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:      "flag_delete_by_flag_total",
			Help:      "Counter events for number of delete per flag.",
			Subsystem: SubSystem,
		}, []string{flagNameLabel}),
		// flagCreateCounterVec counts the number of create per flag
		flagCreateCounterVec: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:      "flag_create_by_flag_total",
			Help:      "Counter events for number of create per flag.",
			Subsystem: SubSystem,
		}, []string{flagNameLabel}),
		// counts the number of call to the validate flags endpoint per outcome
		validateFlagsCounterVec: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:      "validate_flags_total",
			Help:      "Counter events for number of calls to the validate flags endpoint, per outcome.",
			Subsystem: SubSystem,
		}, []string{outcomeLabel}),
	}
}

func registerMetricCollectors(
	reg *prometheus.Registry,
	counters *metricCounters,
	counterVecs metricCounterVecs,
	opts *MetricsOpts,
) error {
	metricToRegister := []prometheus.Collector{
		counterVecs.flagEvaluationCounter,
		counters.allFlagCounter,
		counters.bulkNotModifiedCounter,
		counterVecs.allFlagCounterWithFlag,
		counters.flagChange,
		counters.flagCreateCounter,
		counters.flagDeleteCounter,
		counters.flagUpdateCounter,
		counterVecs.flagUpdateCounterVec,
		counterVecs.flagDeleteCounterVec,
		counterVecs.flagCreateCounterVec,
		counters.forceRefreshCounter,
		counters.typedMetadataCounter,
		counterVecs.validateFlagsCounterVec,
		counterVecs.tlsCertExpiry,
		counterVecs.httpPanics,
		counters.getManifestCounter,
		counters.tlsReloadFailureCounter,
		versioncollector.NewCollector(SubSystem, versionOptions(opts.Version)...),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewGoCollector(),
	}

	if !opts.DisableInProcessEvaluation {
		metricToRegister = append(metricToRegister, counters.collectEvalDataCounter, counters.flagConfigurationCounter)
	}

	// register all the metric in the custom registry
	for _, metric := range metricToRegister {
		err := reg.Register(metric)
		if err != nil {
			return fmt.Errorf("register metric: %w", err)
		}
	}

	return nil
}

// NewMetrics is the constructor for the custom metrics.
func NewMetrics(opts ...MetricsOpts) (*Metrics, error) {
	// default opts
	metricsOpts := &MetricsOpts{
		EnableBulkMetricFlagNames: false,
		Version:                   "",
	}

	if len(opts) > 0 {
		metricsOpts = &opts[0]
	}

	customRegistry := prometheus.NewRegistry()
	counters := newMetricCounters()
	counterVecs := newMetricCounterVecs()

	err := registerMetricCollectors(customRegistry, &counters, counterVecs, metricsOpts)
	if err != nil {
		return &Metrics{}, err
	}

	requestLoggers := &logging.Stats{}

	err = registerRequestLoggers(customRegistry, requestLoggers)
	if err != nil {
		return &Metrics{}, err
	}

	return &Metrics{
		opts:                     *metricsOpts,
		flagEvaluationCounter:    *counterVecs.flagEvaluationCounter,
		allFlagCounter:           counters.allFlagCounter,
		bulkNotModifiedCounter:   counters.bulkNotModifiedCounter,
		allFlagCounterWithFlag:   *counterVecs.allFlagCounterWithFlag,
		collectEvalDataCounter:   counters.collectEvalDataCounter,
		flagChange:               counters.flagChange,
		flagCreateCounter:        counters.flagCreateCounter,
		flagDeleteCounter:        counters.flagDeleteCounter,
		flagUpdateCounter:        counters.flagUpdateCounter,
		flagUpdateCounterVec:     *counterVecs.flagUpdateCounterVec,
		flagDeleteCounterVec:     *counterVecs.flagDeleteCounterVec,
		flagCreateCounterVec:     *counterVecs.flagCreateCounterVec,
		forceRefreshCounter:      counters.forceRefreshCounter,
		typedMetadataCounter:     counters.typedMetadataCounter,
		validateFlagsCounterVec:  *counterVecs.validateFlagsCounterVec,
		flagConfigurationCounter: counters.flagConfigurationCounter,
		getManifestCounter:       counters.getManifestCounter,
		tlsReloadFailureCounter:  counters.tlsReloadFailureCounter,
		tlsCertExpiry:            counterVecs.tlsCertExpiry,
		httpPanics:               counterVecs.httpPanics,
		requestLoggers:           requestLoggers,
		Registry:                 customRegistry,
	}, nil
}

// Enabled reports whether the metrics are set up: the zero value, or no Metrics at all, means that no metric is
// recorded or served.
func (m *Metrics) Enabled() bool {
	return m != nil && m.Registry != nil
}

// IncFlagEvaluation increments the evaluation counter of the named flag.
func (m *Metrics) IncFlagEvaluation(flagName string) {
	if m.flagEvaluationCounter.MetricVec != nil {
		// the label values in the order of the label names, as the vector was made with: no map for each evaluation
		m.flagEvaluationCounter.WithLabelValues(flagName).Inc()
	}
}

// IncFlagNotFoundEvaluation increment the number of evaluation of flags that do not exist.
// We are not using the flag key as label, because every unknown key sent by a client would create
// a new time series that is never deleted.
func (m *Metrics) IncFlagNotFoundEvaluation() {
	if m.flagEvaluationCounter.MetricVec == nil {
		return
	}

	if counter := m.flagNotFoundCounter.Load(); counter != nil {
		(*counter).Inc()

		return
	}

	m.series.mu.Lock()

	counter := m.flagNotFoundCounter.Load()
	if counter == nil {
		made, err := m.flagEvaluationCounter.GetMetricWithLabelValues(FlagNotFoundLabelValue)
		if err != nil {
			m.series.mu.Unlock()

			return
		}

		counter = &made
		m.flagNotFoundCounter.Store(counter)
	}
	m.series.mu.Unlock()

	(*counter).Inc()
}

// IncAllFlag increment the number call to AllFlag.
func (m *Metrics) IncAllFlag(flagNames ...string) {
	if m.allFlagCounter != nil {
		m.allFlagCounter.Inc()
	}

	if m.ShouldCollectBulkMetrics() {
		for _, flagName := range flagNames {
			m.allFlagCounterWithFlag.WithLabelValues(flagName).Inc()
		}
	}
}

// IncAllFlagCall increments the number of calls to AllFlag, with no series by flag name: the caller counts each flag
// of the answer on the series that its flag set resolved ([FlagSeries.CountBulk]), or by name ([Metrics.IncBulkFlag]).
func (m *Metrics) IncAllFlagCall() {
	if m.allFlagCounter != nil {
		m.allFlagCounter.Inc()
	}
}

// IncTypedMetadataAnswer counts one OFREP single answer whose metadata was sent from typed fields: the answer of a flag
// with no metadata of its own, which costs no map. A flag with metadata of its own is never counted.
func (m *Metrics) IncTypedMetadataAnswer() {
	if m.typedMetadataCounter != nil {
		m.typedMetadataCounter.Inc()
	}
}

// IncBulkNotModified counts a bulk request that was answered 304 from the remembered tag: the request is counted as a
// bulk answer too ([Metrics.IncAllFlagCall]), and no flag was evaluated for it.
func (m *Metrics) IncBulkNotModified() {
	if m.bulkNotModifiedCounter != nil {
		m.bulkNotModifiedCounter.Inc()
	}
}

// IncBulkFlag counts one flag in a bulk evaluation by its name, when per-flag-name metrics are collected.
func (m *Metrics) IncBulkFlag(flagName string) {
	if m.ShouldCollectBulkMetrics() {
		m.allFlagCounterWithFlag.WithLabelValues(flagName).Inc()
	}
}

// IncForceRefresh increment the number call to ForceRefresh.
func (m *Metrics) IncForceRefresh() {
	if m.forceRefreshCounter != nil {
		m.forceRefreshCounter.Inc()
	}
}

// IncTLSReloadFailure counts a reload of a listener certificate that failed.
func (m *Metrics) IncTLSReloadFailure() {
	if m.tlsReloadFailureCounter != nil {
		m.tlsReloadFailureCounter.Inc()
	}
}

// SetTLSCertificateExpiry records the end of the validity of the certificate that the named listener serves.
func (m *Metrics) SetTLSCertificateExpiry(listener string, notAfter time.Time) {
	if m.tlsCertExpiry != nil {
		m.tlsCertExpiry.With(prometheus.Labels{labelListener: listener}).Set(float64(notAfter.Unix()))
	}
}

// IncHTTPPanic counts a panic of a request that the relay recovered, for a listener (ListenerAPI, ListenerOps). Both
// series are present at zero from the start.
func (m *Metrics) IncHTTPPanic(listener string) {
	if m == nil || m.httpPanics == nil {
		return
	}

	counter, err := m.httpPanics.GetMetricWithLabelValues(listener)
	if err == nil {
		counter.Inc()
	}
}

// IncValidateFlags increment the number of call to the validate flags endpoint for the given outcome
// (ValidateFlagsOutcomeValid, ValidateFlagsOutcomeInvalid or ValidateFlagsOutcomeError).
func (m *Metrics) IncValidateFlags(outcome string) {
	if m.validateFlagsCounterVec.MetricVec != nil {
		m.validateFlagsCounterVec.With(prometheus.Labels{outcomeLabel: outcome}).Inc()
	}
}

// IncCollectEvalData is collecting the number of events collected through the API.
func (m *Metrics) IncCollectEvalData(numberEvents float64) {
	if m.collectEvalDataCounter != nil {
		m.collectEvalDataCounter.Add(numberEvents)
	}
}

// IncFlagUpdated is incrementing the counters when a flag is updated.
func (m *Metrics) IncFlagUpdated(flagName string) {
	if m.flagUpdateCounterVec.MetricVec != nil {
		m.flagUpdateCounterVec.With(prometheus.Labels{flagNameLabel: flagName}).Inc()
		m.flagUpdateCounter.Inc()
	}
}

// IncFlagDeleted is incrementing the counters when a flag is deleted.
func (m *Metrics) IncFlagDeleted(flagName string) {
	if m.flagDeleteCounterVec.MetricVec != nil {
		m.flagDeleteCounterVec.With(prometheus.Labels{flagNameLabel: flagName}).Inc()
		m.flagDeleteCounter.Inc()
	}
}

// IncFlagCreated is incrementing the counters when a flag is created.
func (m *Metrics) IncFlagCreated(flagName string) {
	if m.flagCreateCounterVec.MetricVec != nil {
		m.flagCreateCounterVec.With(prometheus.Labels{flagNameLabel: flagName}).Inc()
		m.flagCreateCounter.Inc()
	}
}

// IncFlagChange is incrementing the counters when a flag is created, updated or deleted.
func (m *Metrics) IncFlagChange() {
	if m.flagChange != nil {
		m.flagChange.Inc()
	}
}

// IncFlagConfigurationCall is incrementing the counters when the flag configuration endpoint is called.
func (m *Metrics) IncFlagConfigurationCall() {
	if m.flagConfigurationCounter != nil {
		m.flagConfigurationCounter.Inc()
	}
}

// IncGetManifestCall is incrementing the counters when the manifest endpoint is called.
func (m *Metrics) IncGetManifestCall() {
	if m.getManifestCounter != nil {
		m.getManifestCounter.Inc()
	}
}

// ShouldCollectBulkMetrics reports whether per-flag-name metrics are collected for bulk evaluations.
func (m *Metrics) ShouldCollectBulkMetrics() bool {
	return m.opts.EnableBulkMetricFlagNames && m.allFlagCounterWithFlag.MetricVec != nil
}

// Gatherer returns what the /metrics endpoint serves. With exposeLegacy it also serves every series of
// the SubSystem under its LegacySubSystem name (semaphore_flag_evaluations_total is also exposed as
// gofeatureflag_flag_evaluations_total), so the dashboards and alerts of GO Feature Flag keep working.
func (m *Metrics) Gatherer(exposeLegacy bool) MetricsGatherer {
	return MetricsGatherer{
		source:       m.Registry,
		exposeLegacy: exposeLegacy,
	}
}

// Gather returns the metric families from the source, adding LegacySubSystem copies when exposeLegacy is enabled.
func (g MetricsGatherer) Gather() ([]*dto.MetricFamily, error) {
	families, err := g.source.Gather()
	if !g.exposeLegacy {
		if err != nil {
			return families, fmt.Errorf("gathering the metrics: %w", err)
		}

		return families, nil
	}

	prefix := SubSystem + "_"
	out := make([]*dto.MetricFamily, 0, len(families)*metricsPerFamily)

	out = append(out, families...)
	for _, family := range families {
		name := family.GetName()
		if !strings.HasPrefix(name, prefix) {
			continue
		}

		clone, ok := proto.Clone(family).(*dto.MetricFamily)
		if !ok {
			continue
		}

		clone.Name = new(LegacySubSystem + "_" + legacyMetricName(strings.TrimPrefix(name, prefix)))
		out = append(out, clone)
	}
	// the exposition format wants the families sorted by name, as prom.Gatherers does.
	slices.SortFunc(out, func(a, b *dto.MetricFamily) int { return cmp.Compare(a.GetName(), b.GetName()) })

	if err != nil {
		// the families that were gathered before the failure are still returned, as prom.Gatherers does.
		return out, fmt.Errorf("gathering the metrics: %w", err)
	}

	return out, nil
}

// legacyMetricName is the name GO Feature Flag gave to the metric that Semaphore names name (without the
// prefix). The five metrics that were renamed to follow the Prometheus naming conventions keep their historical
// names under the legacy prefix, so the existing dashboards and alerts keep working.
func legacyMetricName(name string) string {
	switch name {
	case "all_flags_evaluations_with_flag_total":
		return "all_flags_evaluations_total_with_flag"
	case "flag_update_by_flag_total":
		return "flag_update"
	case "flag_delete_by_flag_total":
		return "flag_delete"
	case "flag_create_by_flag_total":
		return "flag_create"
	case "force_refresh_total":
		return "force_refresh"
	default:
		return name
	}
}

// versionOptions overrides the version label of semaphore_build_info with version, if any.
func versionOptions(version string) []versioncollector.Option {
	if version == "" {
		return nil
	}

	return []versioncollector.Option{versioncollector.WithExtraConstLabels(prometheus.Labels{"version": version})}
}
