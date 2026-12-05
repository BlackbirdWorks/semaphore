// Package usagefixture holds the usage records the tests of every exporter send, and the output each wants.
package usagefixture

import (
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
)

// Expected output for [Records], one entry per record.
const (
	// JSONFirst is the JSON of the first record, without the line break.
	JSONFirst = `{"kind":"usage","flagSet":"tenant","key":"my-flag","count":42,` +
		`"lastUsed":"2026-12-09T10:00:42.017Z","windowStart":"2026-12-09T10:00:00.000Z",` +
		`"windowEnd":"2026-12-09T10:01:00.000Z","creationDate":1796810460}`
	// JSONSecond is the JSON of the second record, without the line break.
	JSONSecond = `{"kind":"usage","flagSet":"other","key":"b-flag","count":1,` +
		`"lastUsed":"2026-12-09T10:00:03.000Z","windowStart":"2026-12-09T10:00:00.000Z",` +
		`"windowEnd":"2026-12-09T10:01:00.000Z","creationDate":1796810460}`
	// CSVFirst is the default CSV line of the first record.
	CSVFirst = "usage;tenant;my-flag;42;2026-12-09T10:00:42.017Z;2026-12-09T10:00:00.000Z;2026-12-09T10:01:00.000Z\n"
	// CSVSecond is the default CSV line of the second record.
	CSVSecond = "usage;other;b-flag;1;2026-12-09T10:00:03.000Z;2026-12-09T10:00:00.000Z;2026-12-09T10:01:00.000Z\n"
	// LogFirst is the default log text of the first record.
	LogFirst = `[2026-12-09T10:01:00Z] flagSet="tenant", flag="my-flag", count=42, lastUsed="2026-12-09T10:00:42.017Z"`
)

const (
	zoneOffset = 3600
	firstCount = 42
	otherAfter = 3
)

// Records returns two usage records. Their instants come in a zone that is not UTC: every output must be UTC.
func Records() []exporter.ExportableEvent {
	zone := time.FixedZone("plus-one", zoneOffset)
	start := time.Date(2026, 12, 9, 11, 0, 0, 0, zone)

	return []exporter.ExportableEvent{
		exporter.NewUsageEvent(
			"tenant",
			"my-flag",
			firstCount,
			start.Add(firstCount*time.Second+17*time.Millisecond),
			start,
			start.Add(time.Minute),
		),
		exporter.NewUsageEvent("other", "b-flag", 1, start.Add(otherAfter*time.Second), start, start.Add(time.Minute)),
	}
}
