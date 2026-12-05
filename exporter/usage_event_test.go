package exporter_test

import (
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// usageWindow() is the start of the window of the records of the tests.
func usageWindow() time.Time { return time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC) }

// The JSON of a usage record is a wire format: its bytes are pinned, and every instant is written in UTC whatever the
// zone it was made in.
func TestUsageEvent_FormatInJSON_Golden(t *testing.T) {
	t.Parallel()

	far := time.FixedZone("far", -(5*3600 + 1800))

	got, err := exporter.NewUsageEvent(
		"tenant<1>",
		"my-flag",
		42,
		usageWindow().Add(42*time.Second+17*time.Millisecond).In(far),
		usageWindow().In(far),
		usageWindow().Add(time.Minute).In(far),
	).FormatInJSON()
	require.NoError(t, err)

	fixture.Assert(t, goldenFS, "json_golden/usage.txt", string(got))
}

func TestUsageEvent_Accessors(t *testing.T) {
	t.Parallel()

	event := exporter.NewUsageEvent(
		"tenant",
		"my-flag",
		3,
		usageWindow(),
		usageWindow(),
		usageWindow().Add(time.Minute),
	)

	assert.Equal(t, "my-flag", event.GetKey())
	assert.Equal(t, "tenant", event.GetUserKey(), "the flag set is what a sink partitions by")
	assert.Equal(t, usageWindow().Add(time.Minute).Unix(), event.GetCreationDate())
	assert.Equal(t, exporter.UsageKind, event.Kind)
}

func TestUsageEvent_FormatInCSV(t *testing.T) {
	t.Parallel()

	event := exporter.NewUsageEvent(
		"tenant", "my-flag", 3, usageWindow().Add(time.Second), usageWindow(), usageWindow().Add(time.Minute),
	)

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
			want: "usage;tenant;my-flag;3;2026-12-09T10:00:01.000Z;2026-12-09T10:00:00.000Z;2026-12-09T10:01:00.000Z;" +
				"1796810460\n",
		},
		{name: "the formatted date is UTC", tmpl: "{{ .FormattedDate}}", want: "2026-12-09T10:01:00Z"},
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
