// Package usagefixture holds the usage records the tests of every exporter send, and the output each wants.
package usagefixture

import (
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// layout is the documented layout of the instants of a usage record: RFC 3339 in UTC, to the millisecond.
const layout = "2006-01-02T15:04:05.000Z07:00"

const (
	zoneOffset = 3600
	firstCount = 42
	otherAfter = 3
)

// Start is the start of the window of [Records]: the static instant of the tests.
func Start() time.Time { return clocktest.Instant() }

// stamp is the text of an instant of a usage record.
func stamp(at time.Time) string { return at.UTC().Format(layout) }

// firstUsed and secondUsed are the instants the two records were last used.
func firstUsed() time.Time { return Start().Add(firstCount*time.Second + 17*time.Millisecond) }

func secondUsed() time.Time { return Start().Add(otherAfter * time.Second) }

// end is the end of the window of both records.
func end() time.Time { return Start().Add(time.Minute) }

// Expected output for [Records], built from the instants of the records with the documented layout.

// JSONFirst is the JSON of the first record, without the line break.
func JSONFirst() string {
	return fmt.Sprintf(`{"kind":"usage","flagSet":"tenant","key":"my-flag","count":42,`+
		`"lastUsed":%q,"windowStart":%q,"windowEnd":%q,"creationDate":%d}`,
		stamp(firstUsed()), stamp(Start()), stamp(end()), end().Unix())
}

// JSONSecond is the JSON of the second record, without the line break.
func JSONSecond() string {
	return fmt.Sprintf(`{"kind":"usage","flagSet":"other","key":"b-flag","count":1,`+
		`"lastUsed":%q,"windowStart":%q,"windowEnd":%q,"creationDate":%d}`,
		stamp(secondUsed()), stamp(Start()), stamp(end()), end().Unix())
}

// CSVFirst is the default CSV line of the first record.
func CSVFirst() string {
	return "usage;tenant;my-flag;42;" + stamp(firstUsed()) + ";" + stamp(Start()) + ";" + stamp(end()) + "\n"
}

// CSVSecond is the default CSV line of the second record.
func CSVSecond() string {
	return "usage;other;b-flag;1;" + stamp(secondUsed()) + ";" + stamp(Start()) + ";" + stamp(end()) + "\n"
}

// LogFirst is the default log text of the first record.
func LogFirst() string {
	return fmt.Sprintf(`[%s] flagSet="tenant", flag="my-flag", count=42, lastUsed=%q`,
		end().UTC().Format(time.RFC3339), stamp(firstUsed()))
}

// LogSecond is the default log text of the second record.
func LogSecond() string {
	return fmt.Sprintf(`[%s] flagSet="other", flag="b-flag", count=1, lastUsed=%q`,
		end().UTC().Format(time.RFC3339), stamp(secondUsed()))
}

// Records returns two usage records. Their instants come in a zone that is not UTC: every output must be UTC.
func Records() []exporter.ExportableEvent {
	zone := time.FixedZone("plus-one", zoneOffset)
	start := Start().In(zone)

	return []exporter.ExportableEvent{
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "tenant",
			Key:         "my-flag",
			Count:       firstCount,
			LastUsed:    start.Add(firstCount*time.Second + 17*time.Millisecond),
			WindowStart: start,
			WindowEnd:   start.Add(time.Minute),
		}),
		exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "other",
			Key:         "b-flag",
			Count:       1,
			LastUsed:    start.Add(otherAfter * time.Second),
			WindowStart: start,
			WindowEnd:   start.Add(time.Minute),
		}),
	}
}
