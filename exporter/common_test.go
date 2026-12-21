package exporter_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	filenameFormatKey                  = "filenameFormat"
	flagVariation                      = "flag-variation"
	kindContextKindUserKeyCreationDate = "{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{" +
		"{ .CreationDate}};{{ .Key}};{{ .Variation}};"
	randomName    = "random-name"
	valueDefaultN = "{{ .Value}};{{ .Default}}\n"
)

func Test_ParseTemplate(t *testing.T) {
	t.Parallel()

	type args struct {
		template        string
		defaultTemplate string
	}

	tests := []struct {
		name    string
		args    args
		wantErr bool
	}{
		{
			name: "Invalid template",
			args: args{
				template: kindContextKindUserKeyCreationDate +
					"{{ .Value}};{{ .Default}",
				defaultTemplate: kindContextKindUserKeyCreationDate +
					valueDefaultN,
			},
			wantErr: true,
		},
		{
			name: "Valid template",
			args: args{
				template: kindContextKindUserKeyCreationDate,
				defaultTemplate: kindContextKindUserKeyCreationDate +
					valueDefaultN,
			},
			wantErr: false,
		},
		{
			name: "empty template use default",
			args: args{
				template: "",
				defaultTemplate: kindContextKindUserKeyCreationDate +
					valueDefaultN,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			//nolint:errcheck // controlled template fixture in test
			defaultT, _ := template.New(randomName).Parse(tt.args.defaultTemplate)

			assert.NotPanics(
				t,
				func() { exporter.ParseTemplate(randomName, tt.args.template, tt.args.defaultTemplate) },
			)

			got := exporter.ParseTemplate(randomName, tt.args.template, tt.args.defaultTemplate)

			if tt.wantErr {
				assert.Equal(
					t, defaultT.Root.String(), got.Root.String(),
					"If template invalid we should use default template",
				)

				return
			}

			assert.NotEqual(t, defaultT, got, "We should not have the same template")
		})
	}
}

func TestComputeFilename(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()

	type args struct {
		template *template.Template
		format   string
	}

	tests := []struct {
		wantErr   assert.ErrorAssertionFunc
		args      args
		name      string
		want      string
		wantRegex string
		calls     int
		wantNames int
	}{
		{
			name: "Nothing to template",
			args: args{
				template: exporter.ParseTemplate(
					filenameFormatKey,
					flagVariation,
					flagVariation,
				),
				format: protocol.FormatJSON,
			},
			want:      flagVariation,
			calls:     1,
			wantNames: 1,
			wantErr:   assert.NoError,
		},
		{
			name: "With extension",
			args: args{
				template: exporter.ParseTemplate(
					filenameFormatKey,
					"flag-variation.{{ .Format }}",
					flagVariation,
				),
				format: protocol.FormatJSON,
			},
			want:      "flag-variation.json",
			calls:     1,
			wantNames: 1,
			wantErr:   assert.NoError,
		},
		{
			name: "Multiple templates",
			args: args{
				template: exporter.ParseTemplate(
					filenameFormatKey,
					"flag-variation-{{ .Hostname}}.{{ .Format}}",
					flagVariation,
				),
				format: protocol.FormatJSON,
			},
			want:      "flag-variation-" + hostname + ".json",
			calls:     1,
			wantNames: 1,
			wantErr:   assert.NoError,
		},
		{
			name: "Timestamp only: every call in one frozen millisecond gets its own name",
			args: args{
				template: exporter.ParseTemplate(
					filenameFormatKey,
					"t-{{ .Timestamp}}.{{ .Format}}",
					flagVariation,
				),
				format: protocol.FormatJSON,
			},
			wantRegex: `^t-[0-9]{25}\.json$`,
			calls:     200,
			wantNames: 200,
			wantErr:   assert.NoError,
		},
		{
			name: "Default template: every call in one frozen millisecond gets its own name",
			args: args{
				template: exporter.ParseTemplate(
					filenameFormatKey,
					"",
					exporter.DefaultFilenameTemplate,
				),
				format: protocol.FormatJSON,
			},
			wantRegex: `^flag-variation-.+-[0-9]{25}\.json$`,
			calls:     200,
			wantNames: 200,
			wantErr:   assert.NoError,
		},
		{
			name: "Without timestamp every call keeps one name",
			args: args{
				template: exporter.ParseTemplate(
					filenameFormatKey,
					"fixed.{{ .Format}}",
					exporter.DefaultFilenameTemplate,
				),
				format: protocol.FormatJSON,
			},
			wantRegex: `^fixed\.json$`,
			calls:     200,
			wantNames: 1,
			wantErr:   assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			seen := map[string]struct{}{}

			for range tt.calls {
				got, err := exporter.ComputeFilename(tt.args.template, tt.args.format, "")
				if !tt.wantErr(
					t,
					err,
					fmt.Sprintf("ComputeFilename(%v, %v)", tt.args.template, tt.args.format),
				) {
					return
				}

				if tt.want != "" {
					assert.Equalf(
						t,
						tt.want,
						got,
						"ComputeFilename(%v, %v)",
						tt.args.template,
						tt.args.format,
					)
				}

				if tt.wantRegex != "" {
					assert.Regexp(t, tt.wantRegex, got)
				}

				seen[got] = struct{}{}
			}

			assert.Len(t, seen, tt.wantNames)
		})
	}
}

func TestFormatEventInCSV(t *testing.T) {
	t.Parallel()

	type args struct {
		csvTemplate *template.Template
		event       *exporter.FeatureEvent
	}

	tests := []struct {
		args    args
		wantErr assert.ErrorAssertionFunc
		name    string
		want    string
	}{
		{
			name: "valid",
			args: args{
				csvTemplate: exporter.ParseTemplate(
					"exporterExample",
					exporter.DefaultCsvTemplate,
					exporter.DefaultCsvTemplate,
				),
				event: &exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Source:       fixtures.SourceServer,
					Version:      "",
					Metadata:     nil,
				},
			},
			want:    "feature;anonymousUser;ABCD;1617970547;random-key;Default;YO;false;SERVER\n",
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.args.event.FormatInCSV(tt.args.csvTemplate)
			if !tt.wantErr(
				t,
				err,
				fmt.Sprintf("FormatInCSV(%v, %v)", tt.args.csvTemplate, tt.args.event),
			) {
				return
			}

			assert.Equalf(
				t,
				tt.want,
				string(got),
				"FormatInCSV(%v, %v)",
				tt.args.csvTemplate,
				tt.args.event,
			)
		})
	}
}

func TestFormatEventInJSON(t *testing.T) {
	t.Parallel()

	type args struct {
		event *exporter.FeatureEvent
	}

	tests := []struct {
		args    args
		wantErr assert.ErrorAssertionFunc
		name    string
		want    string
	}{
		{
			name: "valid",
			args: args{event: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value:        "YO",
				Default:      false,
				Source:       fixtures.SourceServer,
				Version:      "",
				Metadata:     nil,
			}},
			want: "{\"kind\":\"feature\",\"contextKind\":\"anonymousUser\",\"userKey\":\"ABCD\",\"creationDate\":161797" +
				"0547,\"key\":\"random-key\",\"variation\":\"Default\",\"value\":\"YO\",\"default\":false,\"version\":\"\"," +
				"\"source\":\"SERVER\"}\n",
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.args.event.FormatInJSON()
			if !tt.wantErr(t, err, fmt.Sprintf("FormatInJSON(%v)", tt.args.event)) {
				return
			}

			assert.Equalf(t, tt.want, string(got), "FormatInJSON(%v)", tt.args.event)
		})
	}
}

// The default CSV template and file name depend on the kind of the event: usage records have their own.
func TestDefaultTemplatesFor(t *testing.T) {
	t.Parallel()

	usage := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     "set",
		Key:         "flag",
		Count:       1,
		LastUsed:    time.Time{},
		WindowStart: time.Time{},
		WindowEnd:   time.Time{},
	})

	tests := []struct {
		event        exporter.ExportableEvent
		name         string
		wantCSV      string
		wantFilename string
	}{
		{
			name: "usage record", event: usage,
			wantCSV: exporter.DefaultUsageCsvTemplate, wantFilename: exporter.DefaultUsageFilenameTemplate,
		},
		{
			name: "feature event", event: new(exporter.FeatureEvent),
			wantCSV: exporter.DefaultCsvTemplate, wantFilename: exporter.DefaultFilenameTemplate,
		},
		{
			name: "tracking event", event: new(exporter.TrackingEvent),
			wantCSV: exporter.DefaultTrackingCsvTemplate, wantFilename: exporter.DefaultFilenameTemplate,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantCSV, exporter.DefaultCsvTemplateFor(tt.event))
			assert.Equal(t, tt.wantFilename, exporter.DefaultFilenameTemplateFor(tt.event))
		})
	}

	assert.True(t, strings.HasPrefix(exporter.DefaultUsageFilenameTemplate, "flag-usage-"))
	assert.NotEqual(t, exporter.DefaultFilenameTemplate, exporter.DefaultUsageFilenameTemplate)
}

// ComputeFilename writes the host name it is given, and the name of the machine when it is empty.
func TestComputeFilename_Hostname(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	machine, _ := os.Hostname()

	tests := []struct {
		name     string
		hostname string
		want     string
	}{
		{name: "the given host name", hostname: "relay-7", want: "relay-7"},
		{name: "the name of the machine when empty", hostname: "", want: machine},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := exporter.ComputeFilename(
				template.Must(template.New("n").Parse("h-{{ .Hostname}}")), "json", tt.hostname)
			require.NoError(t, err)
			assert.Equal(t, "h-"+tt.want, got)
		})
	}
}
