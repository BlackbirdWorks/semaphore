package exporter_test

import (
	"strings"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
)

// plainEvent is an event of a type the package does not know: it is measured by its JSON form.
type plainEvent struct {
	err  error
	json []byte
}

func (plainEvent) GetUserKey() string              { return "" }
func (plainEvent) GetKey() string                  { return "" }
func (plainEvent) GetCreationDate() int64          { return 0 }
func (p plainEvent) FormatInJSON() ([]byte, error) { return p.json, p.err }
func (plainEvent) FormatInCSV(*template.Template) ([]byte, error) {
	return nil, nil
}

// TestEventSize: the size of an event is cheap: its strings by their length plus a constant, so it grows by exactly the
// bytes of a string that is added, and it is the JSON length only for an event of another type.
func TestEventSize(t *testing.T) {
	t.Parallel()

	const extra = 1 << 20

	feature := func(mutate func(*exporter.FeatureEvent)) exporter.ExportableEvent {
		event := bytesEvent("a")
		mutate(event)

		return event
	}

	tests := []struct {
		base      exporter.ExportableEvent
		grown     exporter.ExportableEvent
		name      string
		wantExtra int
	}{
		{name: "feature user key", base: bytesEvent("a"), wantExtra: extra,
			grown: feature(func(e *exporter.FeatureEvent) { e.UserKey += strings.Repeat("k", extra) })},
		{
			name:      "feature metadata string",
			base:      bytesEvent("a"),
			wantExtra: extra + len("m") + 16,
			grown: feature(
				func(e *exporter.FeatureEvent) { e.Metadata = map[string]any{"m": strings.Repeat("k", extra)} },
			),
		},
		{name: "tracking details string", base: new(exporter.TrackingEvent), wantExtra: extra + len("m") + 16,
			grown: trackingWith(func(e *exporter.TrackingEvent) {
				e.TrackingDetails = map[string]any{"m": strings.Repeat("k", extra)}
			})},
		{name: "feature kind", base: bytesEvent("a"), wantExtra: extra,
			grown: feature(func(e *exporter.FeatureEvent) { e.Kind += strings.Repeat("k", extra) })},
		{name: "tracking kind", base: new(exporter.TrackingEvent), wantExtra: extra,
			grown: trackingWith(func(e *exporter.TrackingEvent) { e.Kind = strings.Repeat("k", extra) })},
		{name: "usage key", base: new(exporter.UsageEvent), wantExtra: extra,
			grown: usageWithKey(strings.Repeat("k", extra))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantExtra, exporter.EventSize(tt.grown)-exporter.EventSize(tt.base))
		})
	}
}

// TestEventSize_OfAnEventOfAnotherType: it is the length of its JSON form, or one byte when it cannot be formatted.
func TestEventSize_OfAnEventOfAnotherType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		event    plainEvent
		wantSize int
	}{
		{name: "formatted", event: plainEvent{json: []byte(`{"a":1}` + "\n")}, wantSize: 8},
		{name: "cannot be formatted", event: plainEvent{err: errRandom}, wantSize: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantSize, exporter.EventSize(tt.event))
		})
	}
}

// usageWithKey returns a usage event of the flag key.
func usageWithKey(key string) *exporter.UsageEvent {
	event := new(exporter.UsageEvent)
	event.Key = key

	return event
}

// TestEventSize_ValueThatHoldsItself: a value of the Go API that contains itself is measured, not walked for ever, and
// a deep value without a cycle is counted to its end.
func TestEventSize_ValueThatHoldsItself(t *testing.T) {
	t.Parallel()

	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	cyclic["list"] = []any{cyclic, cyclic}

	deep := any("leaf")
	for range 100 {
		deep = map[string]any{"k": deep}
	}

	tests := []struct {
		value any
		name  string
		min   int
	}{
		{name: "map that holds itself", value: cyclic, min: 1},
		{name: "deep value without a cycle", value: deep, min: 100 * 17},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := bytesEvent("a")
			event.Value = tt.value

			assert.GreaterOrEqual(t, exporter.EventSize(event), tt.min)
		})
	}
}
