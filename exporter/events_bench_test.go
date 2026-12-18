package exporter_test

import (
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

// BenchmarkManagerAddEventQueued measures AddEvent alone: the threshold of the exporter is never reached and the
// store is bounded, so no flush runs and the figure is the cost of one add.
func BenchmarkManagerAddEventQueued(b *testing.B) {
	mgr := exporter.NewManager[exporter.ExportableEvent](
		[]exporter.Config{{
			Exporter:         loadtest.NewExporter(loadtest.ExporterDiscard),
			FlushInterval:    time.Hour,
			MaxEventInMemory: 1 << 40,
			MaxQueuedEvents:  1000,
		}},
		time.Hour, nil)

	event := exporter.ExportableEvent(benchEvent())

	b.ReportAllocs()

	for b.Loop() {
		mgr.AddEvent(event)
	}
}

// BenchmarkManagerFlushExportable measures AddEvent with a flush every 100 events: the cost of one event, with the
// share of the hand-over of the batch to the exporter.
func BenchmarkManagerFlushExportable(b *testing.B) {
	mgr := exporter.NewManager[exporter.ExportableEvent](
		[]exporter.Config{{
			Exporter:         loadtest.NewExporter(loadtest.ExporterDiscard),
			FlushInterval:    time.Hour,
			MaxEventInMemory: 100,
		}},
		time.Hour, nil)

	event := exporter.ExportableEvent(benchEvent())

	b.ReportAllocs()

	for b.Loop() {
		mgr.AddEvent(event)
	}
}

// BenchmarkFormatInCSV measures the CSV line of an event with a template that does not use the formatted date, and
// with one that does.
func BenchmarkFormatInCSV(b *testing.B) {
	plain := template.Must(template.New("plain").Parse(`{{ .UserKey}};{{ .Key}};{{ .Value}};{{ .Variation}}`))
	dated := template.Must(template.New("dated").Parse(`{{ .FormattedDate}};{{ .UserKey}};{{ .Key}}`))

	events := map[string]exporter.ExportableEvent{
		"feature": benchEvent(),
		"usage":   &exporter.UsageEvent{Kind: "usage", Key: benchFlagKey, Count: 3, CreationDate: 1_780_999_260},
	}

	for name, event := range events {
		for tmplName, tmpl := range map[string]*template.Template{"plain": plain, "dated": dated} {
			if name == "usage" && tmplName == "plain" {
				tmpl = template.Must(template.New("usagePlain").Parse(`{{ .Key}};{{ .Count}}`))
			}

			b.Run(name+"/"+tmplName, func(b *testing.B) {
				b.ReportAllocs()

				for b.Loop() {
					_, err := event.FormatInCSV(tmpl)
					require.NoError(b, err)
				}
			})
		}
	}
}
