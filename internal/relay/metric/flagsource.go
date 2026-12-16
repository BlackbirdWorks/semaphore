package metric

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
)

// FlagSourceStatus is what the collector of the flag sources reads at each scrape.
type FlagSourceStatus struct {
	// LastPass is the end of the last pass of the change source; zero when there was none.
	LastPass time.Time
	// State is the state of the cache directory.
	State cachestate.StateStatus
	// Passes and PassFailures count the passes of the change source that ended and the ones that failed.
	Passes       uint64
	PassFailures uint64
	// Rereads counts the reads that a store repeated because a value changed while it was read; RereadsExhausted the
	// object reads that ended because it kept changing, with the previous flags kept.
	Rereads          uint64
	RereadsExhausted uint64
	// Generation is the generation of the flag data.
	Generation uint64
	// Invalid, FlagSets and Flags count the flag set files that cannot be served, the flag sets and the flags that the
	// last applied pass computed.
	Invalid  int
	FlagSets int
	Flags    int
	// IncompleteSources counts the places the last pass could not list: their flag sets stay as they were.
	IncompleteSources int
}

// FlagSource exposes the state of the change source and of the flag data, read at scrape time. There is no per-object
// or per-flag label: the number of series does not grow with the number of flag sets or files.
type FlagSource struct {
	status func() FlagSourceStatus
	desc   flagSourceDescs
}

type flagSourceDescs struct {
	generation   *prometheus.Desc
	passes       *prometheus.Desc
	passFailures *prometheus.Desc
	rereads      *prometheus.Desc
	exhausted    *prometheus.Desc
	invalid      *prometheus.Desc
	incomplete   *prometheus.Desc
	flagSets     *prometheus.Desc
	flags        *prometheus.Desc
	lastPass     *prometheus.Desc
	saves        *prometheus.Desc
	restore      *prometheus.Desc
}

var _ prometheus.Collector = (*FlagSource)(nil)

// restoreResults is the closed set of the restore results.
func restoreResults() []string {
	return []string{
		cachestate.RestoreRestored, cachestate.RestorePartial, cachestate.RestoreEmpty,
		cachestate.RestoreFailed, cachestate.RestoreDisabled,
	}
}

const nanosPerSecond = 1e9

// NewFlagSource registers the collector of the flag sources on reg. status is called at every scrape and must not
// block.
func NewFlagSource(reg prometheus.Registerer, status func() FlagSourceStatus) (*FlagSource, error) {
	name := func(suffix string) string { return prometheus.BuildFQName(SubSystem, "flagsource", suffix) }
	desc := func(suffix, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(name(suffix), help, labels, nil)
	}

	collector := &FlagSource{
		status: status,
		desc: flagSourceDescs{
			generation: desc("generation",
				"Generation of the flag data the relay computed. The engine may not have applied it: "+
					"semaphore_config_generation{layer=\"applied\"} is the generation that is served."),
			passes: desc("passes_total",
				"Passes of the change source: one list per source and the reads of the changed objects."),
			passFailures: desc("pass_failures_total",
				"Passes that failed as a whole (a list or a read failed): the previous generation stays."),
			rereads: desc("rereads_total",
				"Reads of one object that a store repeated because its value changed while it was read (Valkey and "+
					"Redis). A rising value means writers change a flag set faster than the relay reads it."),
			exhausted: desc("rereads_exhausted_total",
				"Object reads that ended because the value kept changing through every repeat (reason changing): "+
					"the previous flags stay served. Once for each object and pass."),
			invalid: desc("invalid_files",
				"Flag set files that cannot be served as they are now; the files and reasons are in /info."),
			incomplete: desc(
				"incomplete_sources",
				"Places (a connection and a prefix) that the last pass could not list: their flag sets stay as they were.",
			),
			flagSets: desc("flag_sets", "Flag sets of the computed flag data."),
			flags:    desc("flags", "Flags of the flag files of the computed flag data."),
			lastPass: desc(
				"last_pass_timestamp_seconds",
				"Unix time of the last successful pass; 0 when there was none.",
			),
			saves: desc("state_saves_total",
				"Writes of the cache directory by result (ok, partial, error); a failed write never stops polling. "+
					"partial is a write that kept only part of the objects because of the byte budget.", "result"),
			restore: desc("state_restore_total",
				"Restore of the cache directory at start by result (restored, partial, empty, failed, disabled).",
				"result"),
		},
	}

	err := reg.Register(collector)
	if err != nil {
		return nil, fmt.Errorf("register flag source metrics: %w", err)
	}

	return collector, nil
}

// Describe implements [prometheus.Collector].
func (m *FlagSource) Describe(descs chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{
		m.desc.generation, m.desc.passes, m.desc.passFailures, m.desc.rereads, m.desc.exhausted,
		m.desc.invalid, m.desc.incomplete,
		m.desc.flagSets, m.desc.flags,
		m.desc.lastPass, m.desc.saves, m.desc.restore,
	} {
		descs <- desc
	}
}

// Collect implements [prometheus.Collector].
func (m *FlagSource) Collect(metrics chan<- prometheus.Metric) {
	status := m.status()

	gauge := func(desc *prometheus.Desc, value float64, labels ...string) {
		metrics <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	counter := func(desc *prometheus.Desc, value float64, labels ...string) {
		metrics <- prometheus.MustNewConstMetric(desc, prometheus.CounterValue, value, labels...)
	}

	last := 0.0
	if !status.LastPass.IsZero() {
		last = float64(status.LastPass.UnixNano()) / nanosPerSecond
	}

	gauge(m.desc.generation, float64(status.Generation))
	counter(m.desc.passes, float64(status.Passes))
	counter(m.desc.passFailures, float64(status.PassFailures))
	counter(m.desc.rereads, float64(status.Rereads))
	counter(m.desc.exhausted, float64(status.RereadsExhausted))
	gauge(m.desc.invalid, float64(status.Invalid))
	gauge(m.desc.incomplete, float64(status.IncompleteSources))
	gauge(m.desc.flagSets, float64(status.FlagSets))
	gauge(m.desc.flags, float64(status.Flags))
	gauge(m.desc.lastPass, last)

	m.collectState(&status, counter)
}

// collectState emits the series of the cache directory: the restore result when one is installed or refused, the
// writes only when one is installed.
func (m *FlagSource) collectState(status *FlagSourceStatus, counter func(*prometheus.Desc, float64, ...string)) {
	state := status.State
	if !state.Enabled && state.Restore != cachestate.RestoreDisabled {
		return
	}

	for _, result := range restoreResults() {
		value := 0.0
		if state.Restore == result {
			value = 1
		}

		counter(m.desc.restore, value, result)
	}

	if !state.Enabled {
		return
	}

	counter(m.desc.saves, float64(state.Saves-state.SaveErrors-state.PartialSaves), "ok")
	counter(m.desc.saves, float64(state.PartialSaves), "partial")
	counter(m.desc.saves, float64(state.SaveErrors), "error")
}
