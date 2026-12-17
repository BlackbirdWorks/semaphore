package exporter

import (
	jsonv2 "encoding/json/v2"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// countWriter counts the bytes that are written to it, and keeps none.
type countWriter struct{ n int }

func (c *countWriter) Write(p []byte) (int, error) {
	c.n += len(p)

	return len(p), nil
}

// EventSize is the size of an event for the byte limit of an exporter: the length of its JSON form, which ends with
// the line break that separates two events in a file. An event that cannot be formatted counts as one byte.
func EventSize(event ExportableEvent) int {
	switch event.(type) {
	case *FeatureEvent, *TrackingEvent, *UsageEvent:
		// the built-in events are written as their JSON and a line break: count that without keeping the bytes
		var counter countWriter

		err := jsonv2.MarshalWrite(&counter, event, jsonkit.Wire())
		if err != nil {
			return 1
		}

		return counter.n + len("\n")
	default:
		raw, err := event.FormatInJSON()
		if err != nil {
			return 1
		}

		return len(raw)
	}
}
