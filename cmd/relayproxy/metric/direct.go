package metric

import (
	"fmt"

	prom "github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
)

// Direct exposes the [directsource.Status] of the relay that reads flag set files itself, read at scrape time. There
// is no label: the number of series does not grow with the number of flag sets or files.
type Direct struct {
	status func() directsource.Status
	desc   [6]*prom.Desc
}

// NewDirect registers the collector of the direct source on reg. status is called at every scrape and must not block.
func NewDirect(reg prom.Registerer, status func() directsource.Status) (*Direct, error) {
	name := func(suffix string) string { return prom.BuildFQName(SubSystem, "direct", suffix) }
	desc := func(suffix, help string) *prom.Desc { return prom.NewDesc(name(suffix), help, nil, nil) }

	collector := &Direct{
		status: status,
		desc: [6]*prom.Desc{
			desc(
				"rounds_total",
				"Rounds of the direct source: one list per source and the reads of the changed objects.",
			),
			desc(
				"round_failures_total",
				"Rounds that failed as a whole (a list or a read failed): the previous generation stays.",
			),
			desc(
				"invalid_files",
				"Flag set files that cannot be served as they are now; the files and reasons are in /info.",
			),
			desc("flag_sets", "Flag sets of the computed manifest."),
			desc("flags", "Flags of the flag files of the computed manifest."),
			desc("last_round_timestamp_seconds", "Unix time of the last successful round; 0 when there was none."),
		},
	}

	err := reg.Register(collector)
	if err != nil {
		return nil, fmt.Errorf("register direct source metrics: %w", err)
	}

	return collector, nil
}

// Describe implements [prom.Collector].
func (d *Direct) Describe(descs chan<- *prom.Desc) {
	for _, desc := range d.desc {
		descs <- desc
	}
}

// Collect implements [prom.Collector].
func (d *Direct) Collect(metrics chan<- prom.Metric) {
	status := d.status()

	var last float64
	if !status.LastRound.IsZero() {
		last = float64(status.LastRound.Unix())
	}

	metrics <- prom.MustNewConstMetric(d.desc[0], prom.CounterValue, float64(status.Rounds))
	metrics <- prom.MustNewConstMetric(d.desc[1], prom.CounterValue, float64(status.Failures))
	metrics <- prom.MustNewConstMetric(d.desc[2], prom.GaugeValue, float64(len(status.Invalid)))
	metrics <- prom.MustNewConstMetric(d.desc[3], prom.GaugeValue, float64(status.FlagSets))
	metrics <- prom.MustNewConstMetric(d.desc[4], prom.GaugeValue, float64(status.Flags))
	metrics <- prom.MustNewConstMetric(d.desc[5], prom.GaugeValue, last)
}
