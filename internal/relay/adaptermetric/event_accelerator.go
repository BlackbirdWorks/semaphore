package adaptermetric

import (
	"fmt"

	prom "github.com/prometheus/client_golang/prometheus"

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
	messages *prom.Desc
	polls    *prom.Desc
	errors   *prom.Desc
	deletes  *prom.Desc
	restarts *prom.Desc
	up       *prom.Desc
}

var _ prom.Collector = (*EventAccelerator)(nil)

// NewEventAccelerator registers the collector of the accelerator of connectionName on reg. status is called at every
// scrape and must not block ([eventaccel.Accelerator.Status] does not).
func NewEventAccelerator(
	reg prom.Registerer, connectionName string, status func() eventaccel.Status,
) (*EventAccelerator, error) {
	constLabels := prom.Labels{labelConnection: connectionName}
	name := func(suffix string) string { return prom.BuildFQName(metric.SubSystem, "flagsource_events", suffix) }

	collector := &EventAccelerator{
		status: status,
		messages: prom.NewDesc(
			name("messages_total"),
			"Messages of the event accelerator queue by result (matched: a flag set file or a flag file changed, "+
				"skipped: nothing to "+
				"poll for, malformed: not an S3 event notification).",
			[]string{labelResult},
			constLabels,
		),
		polls: prom.NewDesc(
			name("polls_total"),
			"Requests of a poll made by the event accelerator, by result (requested: the change source was asked, unneeded: "+
				"it turned it down: it had looked already, or it was waiting after failed passes).",
			[]string{labelResult},
			constLabels,
		),
		errors: prom.NewDesc(name("receive_errors_total"),
			"Receives from the event accelerator queue that failed; the polling of the flag set files is not affected.",
			nil, constLabels),
		deletes: prom.NewDesc(name("delete_errors_total"),
			"Deletes of messages from the event accelerator queue that failed; the messages come back after the "+
				"visibility timeout and the polling of the flag set files is not affected.", nil, constLabels),
		restarts: prom.NewDesc(
			name("restarts_total"),
			"Times the event accelerator started again after a failure inside it (a panic); the polling of the flag set "+
				"files is not affected.",
			nil,
			constLabels,
		),
		up: prom.NewDesc(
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

// Describe implements [prom.Collector].
func (e *EventAccelerator) Describe(descs chan<- *prom.Desc) {
	descs <- e.messages

	descs <- e.polls

	descs <- e.errors

	descs <- e.deletes

	descs <- e.restarts

	descs <- e.up
}

// Collect implements [prom.Collector].
func (e *EventAccelerator) Collect(metrics chan<- prom.Metric) {
	status := e.status()

	for _, result := range []string{eventaccel.ResultMatched, eventaccel.ResultSkipped, eventaccel.ResultMalformed} {
		metrics <- prom.MustNewConstMetric(e.messages, prom.CounterValue, float64(status.Messages[result]), result)
	}

	for _, result := range []string{eventaccel.PollRequested, eventaccel.PollUnneeded} {
		metrics <- prom.MustNewConstMetric(e.polls, prom.CounterValue, float64(status.Polls[result]), result)
	}

	metrics <- prom.MustNewConstMetric(e.errors, prom.CounterValue, float64(status.ReceiveErrors))

	metrics <- prom.MustNewConstMetric(e.deletes, prom.CounterValue, float64(status.DeleteErrors))

	metrics <- prom.MustNewConstMetric(e.restarts, prom.CounterValue, float64(status.Restarts))

	up := 0.0
	if status.State == eventaccel.StateListening || status.State == eventaccel.StateDegraded {
		up = 1
	}

	metrics <- prom.MustNewConstMetric(e.up, prom.GaugeValue, up)
}
