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

var _ exporter.Exporter = &Exporter{}

const defaultLoggerFormat = "[{{ .FormattedDate}}] user=\"{{ .UserKey}}\", flag=\"{{ .Key}}\", value=\"{{ .Value}}\""

// Exporter writes evaluation events to the logs.
type Exporter struct {
	logTemplate *template.Template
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
	// an empty batch must not choose the default template: the first event decides it
	if len(events) == 0 {
		return nil
	}

	logger := logctx.From(ctx)

	f.initTemplates.Do(func() {
		defaultFormat := defaultLoggerFormat

		switch {
		case isUsage(events[0]):
			defaultFormat = exporter.DefaultUsageLogFormat
		case isTracking(events[0]):
			defaultFormat = exporter.DefaultTrackingLogFormat
		}

		f.logTemplate = exporter.ParseTemplate("logFormat", f.LogFormat, defaultFormat)
	})

	for _, event := range events {
		log, err := exporter.FormatInText(event, f.logTemplate)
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
