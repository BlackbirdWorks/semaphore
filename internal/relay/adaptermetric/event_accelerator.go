package adaptermetric

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

// The labels of the series of the event accelerator.
const (
	labelConnection = "connection"
	labelResult     = "result"
)

// EventAccelerator exposes the status of the event accelerator of the polling flag source as Prometheus series, read at
// scrape time. The labels are the name of the connection (fixed by the bootstrap file) and two closed sets: the
// result of a message and the result of a request of a poll. It is registered only when the accelerator is
// configured: without it the output of the relay has none of these series.
type EventAccelerator struct {
	status   func() eventaccel.Status
	messages *prometheus.Desc
	polls    *prometheus.Desc
	errors   *prometheus.Desc
	deletes  *prometheus.Desc
	restarts *prometheus.Desc
	up       *prometheus.Desc
}

var _ prometheus.Collector = (*EventAccelerator)(nil)

// NewEventAccelerator registers the collector of the accelerator of connectionName on reg. status is called at every
// scrape and must not block ([eventaccel.Accelerator.Status] does not).
func NewEventAccelerator(
	reg prometheus.Registerer, connectionName string, status func() eventaccel.Status,
) (*EventAccelerator, error) {
	constLabels := prometheus.Labels{labelConnection: connectionName}
	name := func(suffix string) string {
		return prometheus.BuildFQName(metric.SubSystem, "flagsource_events", suffix)
	}

	collector := &EventAccelerator{
		status: status,
		messages: prometheus.NewDesc(
			name("messages_total"),
			"Messages of the event accelerator queue by result (matched: a flag set file or a flag file changed, "+
				"skipped: nothing to "+
				"poll for, malformed: not an S3 event notification).",
			[]string{labelResult},
			constLabels,
		),
		polls: prometheus.NewDesc(
			name("polls_total"),
			"Requests of a poll made by the event accelerator, by result (requested: the change source was asked, unneeded: "+
				"it turned it down: it had looked already, or it was waiting after failed passes).",
			[]string{labelResult},
			constLabels,
		),
		errors: prometheus.NewDesc(name("receive_errors_total"),
			"Receives from the event accelerator queue that failed; the polling of the flag set files is not affected.",
			nil, constLabels),
		deletes: prometheus.NewDesc(name("delete_errors_total"),
			"Deletes of messages from the event accelerator queue that failed; the messages come back after the "+
				"visibility timeout and the polling of the flag set files is not affected.", nil, constLabels),
		restarts: prometheus.NewDesc(
			name("restarts_total"),
			"Times the event accelerator started again after a failure inside it (a panic); the polling of the flag set "+
				"files is not affected.",
			nil,
			constLabels,
		),
		up: prometheus.NewDesc(
			name("up"),
			"1 while the event accelerator queue answers (listening or degraded), 0 otherwise; the relay is ready either way.",
			nil,
			constLabels,
		),
	}

	err := reg.Register(collector)
	if err != nil {
		return nil, fmt.Errorf("register event accelerator metrics: %w", err)
	}

	return collector, nil
}

// Describe implements [prometheus.Collector].
func (e *EventAccelerator) Describe(descs chan<- *prometheus.Desc) {
	descs <- e.messages

	descs <- e.polls

	descs <- e.errors

	descs <- e.deletes

	descs <- e.restarts

	descs <- e.up
}

// Collect implements [prometheus.Collector].
func (e *EventAccelerator) Collect(metrics chan<- prometheus.Metric) {
	status := e.status()

	for _, result := range []string{eventaccel.ResultMatched, eventaccel.ResultSkipped, eventaccel.ResultMalformed} {
		metrics <- prometheus.MustNewConstMetric(
			e.messages,
			prometheus.CounterValue,
			float64(status.Messages[result]),
			result,
		)
	}

	for _, result := range []string{eventaccel.PollRequested, eventaccel.PollUnneeded} {
		metrics <- prometheus.MustNewConstMetric(e.polls, prometheus.CounterValue, float64(status.Polls[result]), result)
	}

	metrics <- prometheus.MustNewConstMetric(e.errors, prometheus.CounterValue, float64(status.ReceiveErrors))

	metrics <- prometheus.MustNewConstMetric(e.deletes, prometheus.CounterValue, float64(status.DeleteErrors))

	metrics <- prometheus.MustNewConstMetric(e.restarts, prometheus.CounterValue, float64(status.Restarts))

	up := 0.0
	if status.State == eventaccel.StateListening || status.State == eventaccel.StateDegraded {
		up = 1
	}

	metrics <- prometheus.MustNewConstMetric(e.up, prometheus.GaugeValue, up)
}
