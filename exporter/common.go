package exporter

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"text/template"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// DefaultCsvTemplate is the template of a CSV line for an evaluation event.
const DefaultCsvTemplate = "{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};" +
	"{{ .Value}};{{ .Default}};{{ .Source}}\n"

// DefaultTrackingCsvTemplate is the template of a CSV line for a tracking event: the leading fields of the evaluation
// template that a [TrackingEvent] has. Upstream GO Feature Flag has no such default: its evaluation template reads
// fields that a tracking event lacks and fails on it. The evaluation context and the tracking details are maps; set
// csvTemplate to write them.
const DefaultTrackingCsvTemplate = "{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}}\n"

// DefaultUsageCsvTemplate is the template of a CSV line for a usage record: the fields of a [UsageEvent].
const DefaultUsageCsvTemplate = "{{ .Kind}};{{ .FlagSet}};{{ .Key}};{{ .Count}};{{ .LastUsed}};{{ .WindowStart}};" +
	"{{ .WindowEnd}}\n"

// DefaultUsageLogFormat is the log template for a usage record.
const DefaultUsageLogFormat = "[{{ .FormattedDate}}] flagSet=\"{{ .FlagSet}}\", flag=\"{{ .Key}}\", " +
	"count={{ .Count}}, lastUsed=\"{{ .LastUsed}}\""

// DefaultTrackingLogFormat is the log template for a tracking event.
const DefaultTrackingLogFormat = "[{{ .FormattedDate}}] user=\"{{ .UserKey}}\", event=\"{{ .Key}}\""

// DefaultFilenameTemplate is the template of the file name of an exported file.
const DefaultFilenameTemplate = "flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}"

// DefaultUsageFilenameTemplate is the template of the file name of an exported file of usage records. It has its own
// prefix, so that the usage files and the feature files of one bucket or directory are told apart by name.
const DefaultUsageFilenameTemplate = "flag-usage-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}"

// timestampSuffixRange is the range of the random digits that follow the milliseconds in the {{ .Timestamp}} field.
const timestampSuffixRange = 1_000_000_000_000

// DefaultCsvTemplateFor returns the default CSV template for the kind of event: usage records and tracking events have
// their own (the fields that the evaluation template names do not exist on them), every other event the one of the
// evaluation events.
func DefaultCsvTemplateFor(event ExportableEvent) string {
	switch event.(type) {
	case *UsageEvent:
		return DefaultUsageCsvTemplate
	case *TrackingEvent:
		return DefaultTrackingCsvTemplate
	}

	return DefaultCsvTemplate
}

// DefaultFilenameTemplateFor returns the default file name template for the kind of event: usage records have their
// own, every other event the one of the evaluation events.
func DefaultFilenameTemplateFor(event ExportableEvent) string {
	if _, ok := event.(*UsageEvent); ok {
		return DefaultUsageFilenameTemplate
	}

	return DefaultFilenameTemplate
}

// ParseTemplate is parsing the template given by the config or use the default template. The template is also
// compiled for CSV output (see csv_cell.go), once, so that it is ready to be shared.
func ParseTemplate(name, templateToParse, defaultTemplate string) *template.Template {
	if templateToParse == "" {
		templateToParse = defaultTemplate
	}

	t, err := template.New(name).Parse(templateToParse)
	if err != nil {
		// the default template is a constant of the exporter: one that does not parse is a defect found by its tests
		t = template.Must(template.New(name).Parse(defaultTemplate))
	}

	prepareCSV(t)

	return t
}

// uniqueTimestamp returns the value of the {{ .Timestamp}} field of a file name: the milliseconds since the epoch
// followed by 12 random decimal digits. The value is not guaranteed to be unique: two flushes in the same
// millisecond draw the same digits, and so get the same name, with a chance of about 1 in 10^12. Flushes in
// different milliseconds have different millisecond digits (the part before the random digits). In practice that
// keeps a store that replaces an object of the same name (S3, GCS, Azure) from losing the events of a flush.
// The value is only digits, so that it stays valid in a file name or an object key, and it sorts by time.
func uniqueTimestamp() string {
	var raw [8]byte

	// crypto/rand.Read never returns an error (Go 1.24 and later): it stops the program if the system has no entropy
	_, _ = rand.Read(raw[:])

	return fmt.Sprintf("%d%012d", clock.Now().UnixMilli(), binary.BigEndian.Uint64(raw[:])%timestampSuffixRange)
}

// ComputeFilename is computing the filename to use for the export file. hostname is the value of {{ .Hostname}}:
// empty is the name of the machine, as the operating system gives it. The {{ .Timestamp}} field is almost always
// different from one call to the next, with the collision chance described at uniqueTimestamp; a template without
// it gives the same name to every call.
func ComputeFilename(tmpl *template.Template, format, hostname string) (string, error) {
	if hostname == "" {
		name, err := os.Hostname()
		if err != nil {
			return "", fmt.Errorf("read the name of the machine: %w", err)
		}

		hostname = name
	}

	timestamp := uniqueTimestamp()
	format = strings.ToLower(format)

	var buf bytes.Buffer

	err := tmpl.Execute(&buf, struct {
		Hostname  string
		Timestamp string
		Format    string
	}{
		Hostname:  hostname,
		Timestamp: timestamp,
		Format:    format,
	})

	return buf.String(), err
}
