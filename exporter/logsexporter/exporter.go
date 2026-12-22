package logsexporter

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"text/template"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const defaultLoggerFormat = "[{{ .FormattedDate}}] user=\"{{ .UserKey}}\", flag=\"{{ .Key}}\", value=\"{{ .Value}}\""

var _ exporter.Exporter = &Exporter{}

// Exporter writes evaluation events to the logs.
type Exporter struct {
	logTemplate      *template.Template
	trackingTemplate *template.Template
	usageTemplate    *template.Template
	// LogFormat is the template configuration of the output format of your log.
	// You can use all the key from the exporter.FeatureEvent + a key called FormattedDate that represent the date with
	// the RFC 3339 Format
	// Default: [{{ .FormattedDate}}] user="{{ .UserKey}}", flag="{{ .Key}}", value="{{ .Value}}" (for a tracking event:
	// [{{ .FormattedDate}}] user="{{ .UserKey}}", event="{{ .Key}}")
	LogFormat     string
	initTemplates sync.Once
}

// Export is saving a collection of events in a file.
func (f *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	if len(events) == 0 {
		return nil
	}

	logger := logctx.From(ctx)

	for _, event := range events {
		log, err := exporter.FormatInText(event, f.templateFor(event))
		if err != nil {
			return fmt.Errorf("format log event: %w", err)
		}

		if isUsage(event) {
			logger.InfoContext(ctx, "usage record", slog.String("event", string(log)))

			continue
		}

		if isTracking(event) {
			logger.InfoContext(ctx, "tracking event", slog.String("event", string(log)))

			continue
		}

		logger.InfoContext(ctx, "feature event", slog.String("event", string(log)))
	}

	return nil
}

// IsBulk returns false: this exporter sends each event on its own as a log line, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
}

// templateFor returns the compiled template for event. A custom LogFormat applies to every event; otherwise each
// event kind keeps its own default template so mixed batches do not fail after the first event.
func (f *Exporter) templateFor(event exporter.ExportableEvent) *template.Template {
	f.initTemplates.Do(func() {
		f.logTemplate = exporter.ParseTemplate("logFormat", f.LogFormat, defaultLoggerFormat)
		if f.LogFormat != "" {
			f.trackingTemplate = f.logTemplate
			f.usageTemplate = f.logTemplate

			return
		}

		f.trackingTemplate = exporter.ParseTemplate("logFormat", "", exporter.DefaultTrackingLogFormat)
		f.usageTemplate = exporter.ParseTemplate("logFormat", "", exporter.DefaultUsageLogFormat)
	})

	switch {
	case isUsage(event):
		return f.usageTemplate
	case isTracking(event):
		return f.trackingTemplate
	default:
		return f.logTemplate
	}
}

// isTracking says whether the event is a tracking event.
func isTracking(event exporter.ExportableEvent) bool {
	_, ok := event.(*exporter.TrackingEvent)

	return ok
}

// isUsage says whether the event is a usage record.
func isUsage(event exporter.ExportableEvent) bool {
	_, ok := event.(*exporter.UsageEvent)

	return ok
}
