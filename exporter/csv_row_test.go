package exporter_test

import (
	"encoding/csv"
	"strings"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

const (
	sourceServer = "SERVER"
	detailsKey   = "value"
	wantFormula  = "'=1+1\n"
	xValueCell   = "x;{{ .Value }}\n"
)

// rowEvent is a feature event whose user key and value the table chooses.
func rowEvent(userKey string, value any) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: kindFeature, ContextKind: contextKindUser, UserKey: userKey, CreationDate: 1, Key: "k",
		Variation: "v", Value: value, Version: "1", Source: sourceServer, Default: false,
		Metadata: map[string]any{"m": "-x"},
	}
}

// TestFeatureEvent_FormatInCSV_Templates checks the CSV rows of templates compiled per action: the value of each
// action is made safe as a cell, the text of the template stays as written.
func TestFeatureEvent_FormatInCSV_Templates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		tmpl  string
		want  string
	}{
		{
			name: "default template, string value", event: rowEvent("u", "YO"), tmpl: exporter.DefaultCsvTemplate,
			want: "feature;user;u;1;k;v;YO;false;SERVER\n",
		},
		{
			name: "default template, negative number", event: rowEvent("u", -1), tmpl: exporter.DefaultCsvTemplate,
			want: "feature;user;u;1;k;v;-1;false;SERVER\n",
		},
		{
			name: "default template, string that looks like a number", event: rowEvent("u", "-1"),
			tmpl: exporter.DefaultCsvTemplate, want: "feature;user;u;1;k;v;'-1;false;SERVER\n",
		},
		{
			name: "default template, bool", event: rowEvent("u", true), tmpl: exporter.DefaultCsvTemplate,
			want: "feature;user;u;1;k;v;true;false;SERVER\n",
		},
		{
			name: "default template, nil value", event: rowEvent("u", nil), tmpl: exporter.DefaultCsvTemplate,
			want: "feature;user;u;1;k;v;<no value>;false;SERVER\n",
		},
		{
			name: "default template, map value with newline", event: rowEvent("u", map[string]any{"a": "x\nrow=1;"}),
			tmpl: exporter.DefaultCsvTemplate, want: "feature;user;u;1;k;v;\"map[a:x row=1;]\";false;SERVER\n",
		},
		{
			name: "default template, user key forges a row", event: rowEvent("a\nfeature;user;evil", "YO"),
			tmpl: exporter.DefaultCsvTemplate,
			want: "feature;user;\"a feature;user;evil\";1;k;v;YO;false;SERVER\n",
		},
		{
			name: "bot example: index into a map", event: &exporter.TrackingEvent{
				Kind: kindTracking, ContextKind: contextKindUser, UserKey: "u", CreationDate: 1, Key: "k",
				EvaluationContext: nil, TrackingDetails: map[string]any{detailsKey: "ok"},
			},
			tmpl: "{{ index .TrackingDetails \"value\" }}\n", want: "ok\n",
		},
		{
			name: "bot example: index into a map, formula", event: &exporter.TrackingEvent{
				Kind: kindTracking, ContextKind: contextKindUser, UserKey: "u", CreationDate: 1, Key: "k",
				EvaluationContext: nil, TrackingDetails: map[string]any{detailsKey: formulaText},
			},
			tmpl: "{{ index .TrackingDetails \"value\" }}\n", want: wantFormula,
		},
		{
			name: "bot example: the template quotes the cell", event: rowEvent("a;b", "YO"),
			tmpl: "\"{{ .UserKey }}\";ok\n", want: "\"a;b\";ok\n",
		},
		{
			name: "bot example: a transformed value", event: rowEvent("x=1+1", "YO"),
			tmpl: "{{ slice .UserKey 1 }}\n", want: wantFormula,
		},
		{
			name: "custom: separator in an unquoted cell is quoted", event: rowEvent("a;b", "YO"),
			tmpl: "x{{ .UserKey }};{{ .Key }}\n", want: "x\"a;b\";k\n",
		},
		{
			name: "custom: newline in a value stays inside one row", event: rowEvent("a\nfeature;evil", "YO"),
			tmpl: "x{{ .UserKey }}\n", want: "x\"a feature;evil\"\n",
		},
		{
			name: "custom: formula after a separator", event: rowEvent("u", formulaText),
			tmpl: xValueCell, want: "x;'=1+1\n",
		},
		{
			name: "custom: negative number stays", event: rowEvent("u", -1.5),
			tmpl: xValueCell, want: "x;-1.5\n",
		},
		{
			name: "custom: plus sign is not a plain number", event: rowEvent("u", "+5"),
			tmpl: xValueCell, want: "x;'+5\n",
		},
		{
			name: "custom: comma separator", event: rowEvent("u", "@SUM(A1)"),
			tmpl: "{{ .Key }},{{ .Value }}\n", want: "k,'@SUM(A1)\n",
		},
		{
			name: "custom: unbalanced literal quote stays as written", event: rowEvent("abc", "YO"),
			tmpl: "\"{{ .UserKey }};k\n", want: "\"abc;k\n",
		},
		{
			name: "custom: literal text after the closing quote stays as written", event: rowEvent("abc", "YO"),
			tmpl: "\"{{ .UserKey }}\"x;k\n", want: "\"abc\"x;k\n",
		},
		{
			name: "custom: carriage return line end", event: rowEvent("u", "YO"),
			tmpl: "x;{{ .Key }}\r\n", want: "x;k\r\n",
		},
		{
			name: "custom: no line end printed, none added", event: rowEvent("u", "YO"),
			tmpl: "x;{{ .Key }}", want: "x;k",
		},
		{
			name: "custom: metadata index", event: rowEvent("u", "YO"),
			tmpl: "x;{{ index .Metadata \"m\" }}\n", want: "x;'-x\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.event.FormatInCSV(template.Must(template.New("t").Parse(tt.tmpl)))
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
			assert.LessOrEqual(t, strings.Count(string(got), "\n"), 1, "one row")
		})
	}
}

// TestFeatureEvent_FormatInCSV_ReadsBack reads the rows of the bot examples with encoding/csv: they are valid CSV.
func TestFeatureEvent_FormatInCSV_ReadsBack(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		tmpl string
		want []string
	}{
		{name: "template quotes the cell", tmpl: "\"{{ .UserKey }}\";ok\n", want: []string{semicolonPair, "ok"}},
		{name: "default shape quotes it", tmpl: "{{ .UserKey }};{{ .Key }}\n", want: []string{semicolonPair, "k"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := rowEvent("a;b", "YO").FormatInCSV(template.Must(template.New("t").Parse(tt.tmpl)))
			require.NoError(t, err)

			reader := csv.NewReader(strings.NewReader(string(got)))
			reader.Comma = ';'

			rows, err := reader.ReadAll()
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, tt.want, rows[0])
		})
	}
}

// BenchmarkFeatureEvent_FormatInCSV measures the CSV line of a feature event with the default template and with a
// custom one.
func BenchmarkFeatureEvent_FormatInCSV(b *testing.B) {
	event := rowEvent("94a25909-20d8-40cc-8500-fee99b569345", "YO")

	templates := map[string]string{
		"default": exporter.DefaultCsvTemplate,
		"custom":  "x;{{ .UserKey }};{{ .Key }};{{ .Value }}\n",
	}

	for name, text := range templates {
		tmpl := exporter.ParseTemplate("t", text, exporter.DefaultCsvTemplate)

		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				_, err := event.FormatInCSV(tmpl)
				require.NoError(b, err)
			}
		})
	}
}

// TestFormatInText checks that a log line is the template output as it is: quotes, semicolons and formulas are not
// touched, because a log line is not a CSV row.
func TestFormatInText(t *testing.T) {
	t.Parallel()

	got, err := exporter.FormatInText(
		rowEvent("=a;\"b\"", "YO"),
		template.Must(template.New("t").Parse("user=\"{{ .UserKey }}\", flag=\"{{ .Key }}\"")),
	)
	require.NoError(t, err)
	assert.Equal(t, "user=\"=a;\"b\"\", flag=\"k\"", string(got))
}
