package metric

import (
	"fmt"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"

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
	// Generation is the generation of the flag data.
	Generation uint64
	// Invalid, FlagSets and Flags count the flag set files that cannot be served, the flag sets and the flags that the
	// last applied pass computed.
	Invalid  int
	FlagSets int
	Flags    int
	// FilesChecked counts the flag and segments files validated since the start, FilesCheckedLastPass the ones the last
	// applied pass validated (a file that did not change is not).
	FilesChecked         uint64
	FilesCheckedLastPass int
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
	generation   *prom.Desc
	passes       *prom.Desc
	passFailures *prom.Desc
	invalid      *prom.Desc
	incomplete   *prom.Desc
	flagSets     *prom.Desc
	flags        *prom.Desc
	lastPass     *prom.Desc
	checked      *prom.Desc
	checkedLast  *prom.Desc
	saves        *prom.Desc
	restore      *prom.Desc
}

var _ prom.Collector = (*FlagSource)(nil)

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
func NewFlagSource(reg prom.Registerer, status func() FlagSourceStatus) (*FlagSource, error) {
	name := func(suffix string) string { return prom.BuildFQName(SubSystem, "flagsource", suffix) }
	desc := func(suffix, help string, labels ...string) *prom.Desc {
		return prom.NewDesc(name(suffix), help, labels, nil)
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
			checked: desc("files_checked_total",
				"Flag and segments files validated since the start. A file whose bytes did not change is not validated again."),
			checkedLast: desc("files_checked_last_pass",
				"Flag and segments files that the last applied pass validated: 0 when no file changed."),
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

// Describe implements [prom.Collector].
func (m *FlagSource) Describe(descs chan<- *prom.Desc) {
	for _, desc := range []*prom.Desc{
		m.desc.generation, m.desc.passes, m.desc.passFailures, m.desc.invalid, m.desc.incomplete,
		m.desc.flagSets, m.desc.flags,
		m.desc.lastPass, m.desc.checked, m.desc.checkedLast, m.desc.saves, m.desc.restore,
	} {
		descs <- desc
	}
}

// Collect implements [prom.Collector].
func (m *FlagSource) Collect(metrics chan<- prom.Metric) {
	status := m.status()

	gauge := func(desc *prom.Desc, value float64, labels ...string) {
		metrics <- prom.MustNewConstMetric(desc, prom.GaugeValue, value, labels...)
	}
	counter := func(desc *prom.Desc, value float64, labels ...string) {
		metrics <- prom.MustNewConstMetric(desc, prom.CounterValue, value, labels...)
	}

	last := 0.0
	if !status.LastPass.IsZero() {
		last = float64(status.LastPass.UnixNano()) / nanosPerSecond
	}

	gauge(m.desc.generation, float64(status.Generation))
	counter(m.desc.passes, float64(status.Passes))
	counter(m.desc.passFailures, float64(status.PassFailures))
	gauge(m.desc.invalid, float64(status.Invalid))
	gauge(m.desc.incomplete, float64(status.IncompleteSources))
	gauge(m.desc.flagSets, float64(status.FlagSets))
	gauge(m.desc.flags, float64(status.Flags))
	gauge(m.desc.lastPass, last)
	counter(m.desc.checked, float64(status.FilesChecked))
	gauge(m.desc.checkedLast, float64(status.FilesCheckedLastPass))

	m.collectState(&status, counter)
}

// collectState emits the series of the cache directory: the restore result when one is installed or refused, the
// writes only when one is installed.
func (m *FlagSource) collectState(status *FlagSourceStatus, counter func(*prom.Desc, float64, ...string)) {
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
