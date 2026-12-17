package exporter_test

import (
	"strconv"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// usageFlagKey is the value of a test record that several rows share.
const usageFlagKey = "my-flag"

// usageTenant is the value of a test record that several rows share.
const usageTenant = "tenant"

// usageLayout is the documented layout of the instants of a usage record: RFC 3339 in UTC, to the millisecond.
const usageLayout = "2006-01-02T15:04:05.000Z07:00"

// usageWindow is the start of the window of the records of the tests: the static instant of the package.
func usageWindow() time.Time { return clocktest.Instant() }

// goldenWindow is the start of the window of the golden file: a literal date on purpose, so that the file pins the
// bytes of the wire format whatever instant the tests use.
func goldenWindow() time.Time { return time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC) }

// stamp is the text of an instant of a usage record.
func stamp(at time.Time) string { return at.UTC().Format(usageLayout) }

// The JSON of a usage record is a wire format: its bytes are pinned, and every instant is written in UTC whatever the
// zone it was made in.
func TestUsageEvent_FormatInJSON_Golden(t *testing.T) {
	t.Parallel()

	far := time.FixedZone("far", -(5*3600 + 1800))

	got, err := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     "tenant<1>",
		Key:         usageFlagKey,
		Count:       42,
		LastUsed:    goldenWindow().Add(42*time.Second + 17*time.Millisecond).In(far),
		WindowStart: goldenWindow().In(far),
		WindowEnd:   goldenWindow().Add(time.Minute).In(far),
	}).FormatInJSON()
	require.NoError(t, err)

	fixture.Assert(t, goldenFS, "json_golden/usage.txt", string(got))
}

// Each instant lands in its own field: the three are different, so that a swap of two of them is seen. The instants
// are written in UTC whatever zone they come in, and the creation date is the end of the window.
func TestNewUsageEvent_EachFieldLandsWhereItShould(t *testing.T) {
	t.Parallel()

	far := time.FixedZone("far", 7*3600)
	lastUsed := goldenWindow().Add(42 * time.Second)
	windowStart := goldenWindow()
	windowEnd := goldenWindow().Add(time.Minute)

	event := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     "set-x",
		Key:         "flag-x",
		Count:       7,
		LastUsed:    lastUsed.In(far),
		WindowStart: windowStart.In(far),
		WindowEnd:   windowEnd.In(far),
	})

	assert.Equal(t, &exporter.UsageEvent{
		Kind:         exporter.UsageKind,
		FlagSet:      "set-x",
		Key:          "flag-x",
		Count:        7,
		LastUsed:     stamp(lastUsed),
		WindowStart:  stamp(windowStart),
		WindowEnd:    stamp(windowEnd),
		CreationDate: windowEnd.Unix(),
	}, event)
}

func TestUsageEvent_Accessors(t *testing.T) {
	t.Parallel()

	event := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         usageFlagKey,
		Count:       3,
		LastUsed:    usageWindow(),
		WindowStart: usageWindow(),
		WindowEnd:   usageWindow().Add(time.Minute),
	})

	assert.Equal(t, "my-flag", event.GetKey())
	assert.Equal(t, "tenant", event.GetUserKey(), "the flag set is what a sink partitions by")
	assert.Equal(t, usageWindow().Add(time.Minute).Unix(), event.GetCreationDate())
	assert.Equal(t, exporter.UsageKind, event.Kind)
}

func TestUsageEvent_FormatInCSV(t *testing.T) {
	t.Parallel()

	event := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         usageFlagKey,
		Count:       3,
		LastUsed:    usageWindow().Add(time.Second),
		WindowStart: usageWindow(),
		WindowEnd:   usageWindow().Add(time.Minute),
	})

	tests := []struct {
		name    string
		tmpl    string
		want    string
		wantErr bool
	}{
		{
			name: "every field",
			tmpl: "{{ .Kind}};{{ .FlagSet}};{{ .Key}};{{ .Count}};{{ .LastUsed}};{{ .WindowStart}};{{ .WindowEnd}};" +
				"{{ .CreationDate}}\n",
			want: "usage;tenant;my-flag;3;" + stamp(usageWindow().Add(time.Second)) + ";" + stamp(usageWindow()) + ";" +
				stamp(usageWindow().Add(time.Minute)) + ";" +
				strconv.FormatInt(usageWindow().Add(time.Minute).Unix(), 10) + "\n",
		},
		{
			// the wire format of the default CSV line, pinned on purpose as text
			name: "wire format of the line", tmpl: exporter.DefaultUsageCsvTemplate,
			want: "usage;tenant;my-flag;3;2025-06-15T12:00:01.000Z;2025-06-15T12:00:00.000Z;2025-06-15T12:01:00.000Z\n",
		},
		{
			name: "the formatted date is UTC", tmpl: "{{ .FormattedDate}}",
			want: usageWindow().Add(time.Minute).UTC().Format(time.RFC3339),
		},
		{name: "a feature field is not there", tmpl: "{{ .Variation}}", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := event.FormatInCSV(template.Must(template.New("csv").Parse(tt.tmpl)))
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}
