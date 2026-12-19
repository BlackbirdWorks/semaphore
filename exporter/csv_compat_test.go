package exporter_test

import (
	"encoding/csv"
	"math/rand/v2"
	"strings"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

const (
	wantGuarded   = "x;'-1\n"
	wantPlain     = "x;-1\n"
	formulaText   = "=1+1"
	tmplSemicolon = "{{ .Kind }};{{ .UserKey }};{{ .Key }}\n"
	tmplComma     = "{{ .Kind }},{{ .UserKey }},{{ .Key }}\n"
	tmplQuoted    = "\"{{ .UserKey }}\";\"{{ .Key }}\"\n"
	tmplHeader    = "kind,user\n{{ .Kind }},{{ .UserKey }}\n"
)

// parsed returns a template as the exporters build it.
func parsed(text string) *template.Template {
	return exporter.ParseTemplate("csv", text, exporter.DefaultCsvTemplate)
}

// TestFeatureEvent_FormatInCSV_MainCompat renders 15 realistic custom templates with harmless values. The wanted
// strings are what the code of the main branch printed, byte for byte.
func TestFeatureEvent_FormatInCSV_MainCompat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		tmpl string
		want string
	}{
		{name: "single line semicolon", tmpl: tmplSemicolon, want: "feature;user-123;my-flag\n"},
		{name: "single line comma", tmpl: tmplComma, want: "feature,user-123,my-flag\n"},
		{name: "quoted cells", tmpl: tmplQuoted, want: "\"user-123\";\"my-flag\"\n"},
		{name: "literal prefix", tmpl: "evt;{{ .Kind }};{{ .UserKey }}\n", want: "evt;feature;user-123\n"},
		{name: "literal plus one cell", tmpl: "{{ .Key }};+1;{{ .UserKey }}\n", want: "my-flag;+1;user-123\n"},
		{name: "header and data line", tmpl: tmplHeader, want: "kind,user\nfeature,user-123\n"},
		{name: "crlf line end", tmpl: "{{ .Kind }};{{ .UserKey }}\r\n", want: "feature;user-123\r\n"},
		{name: "no final newline", tmpl: "{{ .Kind }};{{ .UserKey }}", want: "feature;user-123"},
		{name: "index into a map", tmpl: "{{ index .Metadata \"m\" }};{{ .Key }}\n", want: "meta;my-flag\n"},
		{name: "slice", tmpl: "{{ slice .UserKey 1 }};{{ .Key }}\n", want: "ser-123;my-flag\n"},
		{name: "printf pipeline", tmpl: "{{ .Value | printf \"%v\" }};{{ .Key }}\n", want: "v1;my-flag\n"},
		{
			name: "conditional (row pass)", want: "my-flag;user-123\n",
			tmpl: "{{ if .Default }}d{{ else }}{{ .Key }}{{ end }};{{ .UserKey }}\n",
		},
		{
			name: "range (row pass)", want: "m=meta;my-flag\n",
			tmpl: "{{ range $k, $v := .Metadata }}{{ $k }}={{ $v }};{{ end }}{{ .Key }}\n",
		},
		{
			name: "spaces around actions", want: "feature ; user-123 ; my-flag\n",
			tmpl: "{{ .Kind }} ; {{ .UserKey }} ; {{ .Key }}\n",
		},
		{name: "trim markers", tmpl: "{{- .Kind -}} ; {{- .UserKey }}\n", want: "feature;user-123\n"},
	}

	event := &exporter.FeatureEvent{
		Kind: kindFeature, ContextKind: contextKindUser, UserKey: "user-123", CreationDate: 1, Key: "my-flag",
		Variation: "v", Value: "v1", Version: "1", Source: sourceServer, Default: false,
		Metadata: map[string]any{"m": "meta"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, tmpl := range []*template.Template{parsed(tt.tmpl), template.Must(template.New("raw").Parse(tt.tmpl))} {
				got, err := event.FormatInCSV(tmpl)
				require.NoError(t, err)
				assert.Equal(t, tt.want, string(got))
			}
		})
	}
}

// hostileValues are the values that try to forge a cell, a row or a formula.
func hostileValues() []string {
	return []string{
		"", formulaText, "+1", "-1+1", "@x", "\t=1", "\r=1", "a;b", "a,b", `a"b`, `a,"b`, "a\nb", "a\r\nb", "=a\nb;c",
		`"`, `";"`, "x\r\n=1", `=HYPERLINK("u";"v")`, "'=1",
	}
}

// assertRecords reads the output back with the separator and checks the number of records, the number of cells of
// the last record and that no cell is a formula.
func assertRecords(t *testing.T, out string, comma rune, wantRows, wantCells int) {
	t.Helper()

	reader := csv.NewReader(strings.NewReader(out))
	reader.Comma = comma
	reader.FieldsPerRecord = -1

	rows, err := reader.ReadAll()
	require.NoError(t, err, "output %q", out)
	require.Len(t, rows, wantRows, "output %q", out)

	assert.Len(t, rows[wantRows-1], wantCells, "output %q", out)

	for _, row := range rows {
		for _, cell := range row {
			assert.False(t, cell != "" && strings.ContainsAny(cell[:1], "=+-@\t\r"), "formula cell %q in %q", cell, out)
		}
	}
}

// TestFeatureEvent_FormatInCSV_HostileValues puts a hostile value into every action position of templates that are
// compiled per action: the output has one record for each line of the template, the same cell count as for a
// harmless value, and no formula cell.
func TestFeatureEvent_FormatInCSV_HostileValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tmpl      string
		comma     rune
		wantRows  int
		wantCells int
	}{
		{name: "default template", tmpl: exporter.DefaultCsvTemplate, comma: ';', wantRows: 1, wantCells: 9},
		{name: "semicolon", tmpl: tmplSemicolon, comma: ';', wantRows: 1, wantCells: 3},
		{name: "comma", tmpl: tmplComma, comma: ',', wantRows: 1, wantCells: 3},
		{name: "quoted cells", tmpl: tmplQuoted, comma: ';', wantRows: 1, wantCells: 2},
		{name: "header and data", tmpl: tmplHeader, comma: ',', wantRows: 2, wantCells: 2},
		{
			name: "crlf line end", tmpl: "{{ .Kind }};{{ .UserKey }};{{ .Key }}\r\n", comma: ';',
			wantRows: 1, wantCells: 3,
		},
		{name: "literal cell", tmpl: "{{ .Key }};x;{{ .UserKey }}\n", comma: ';', wantRows: 1, wantCells: 3},
		{name: "printf", tmpl: "{{ printf \"%s\" .UserKey }};{{ .Key }}\n", comma: ';', wantRows: 1, wantCells: 2},
		{name: "pipeline", tmpl: "{{ .UserKey | printf \"%v\" }};{{ .Key }}\n", comma: ';', wantRows: 1, wantCells: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tmpl := parsed(tt.tmpl)

			for _, hostile := range hostileValues() {
				for _, event := range []*exporter.FeatureEvent{rowEvent(hostile, "YO"), rowEvent("u", "YO")} {
					event.Key = hostile
					if hostile == "" {
						event.Key = "k"
					}

					got, err := event.FormatInCSV(tmpl)
					require.NoError(t, err)

					assertRecords(t, string(got), tt.comma, tt.wantRows, tt.wantCells)
				}
			}
		})
	}
}

// TestFeatureEvent_FormatInCSV_Numbers checks that a number stays a number and a string that starts like a formula is
// protected, in a template that is compiled per action.
func TestFeatureEvent_FormatInCSV_Numbers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "numeric -1", value: -1, want: "-1\n"},
		{name: "numeric float", value: -2.5, want: "-2.5\n"},
		{name: "string -1+1", value: "-1+1", want: "'-1+1\n"},
		{name: "string -1", value: "-1", want: "'-1\n"},
		{name: "string +5", value: "+5", want: "'+5\n"},
		{name: "string 1.5", value: "1.5", want: "1.5\n"},
		{name: "float -1.5", value: -1.5, want: "-1.5\n"},
		{name: "bool", value: true, want: "true\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := rowEvent("u", tt.value).FormatInCSV(parsed("{{ .Value }}\n"))
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// TestFeatureEvent_FormatInCSV_NumberTypeFromValue checks that the type of the value, not the rendered text, decides
// whether a number-like cell stays plain, with a custom template: a string "-1" is guarded, the number -1 is not.
// A printf result is a string by type and is guarded; the row pass (control structure) only has the text.
func TestFeatureEvent_FormatInCSV_NumberTypeFromValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		tmpl  string
		value any
		want  string
	}{
		{name: "string -1 prefix", tmpl: xValueCell, value: "-1", want: wantGuarded},
		{name: "number -1 prefix", tmpl: xValueCell, value: -1, want: wantPlain},
		{name: "string +5 prefix", tmpl: xValueCell, value: "+5", want: "x;'+5\n"},
		{name: "float -1.5 prefix", tmpl: xValueCell, value: -1.5, want: "x;-1.5\n"},
		{name: "bool prefix", tmpl: xValueCell, value: false, want: "x;false\n"},
		{name: "printf of number is a string", tmpl: "x;{{ printf \"%d\" .Value }}\n", value: -1, want: wantGuarded},
		{name: "pipeline of string", tmpl: "x;{{ .Value | printf \"%v\" }}\n", value: "-1", want: wantGuarded},
		{name: "index of number", tmpl: "x;{{ index .Metadata \"n\" }}\n", value: nil, want: wantPlain},
		{name: "row pass text rule", tmpl: "{{ if .Key }}x{{ end }};{{ .Value }}\n", value: "-1", want: wantPlain},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := rowEvent("u", tt.value)
			event.Metadata = exporter.FeatureEventMetadata{"n": -1}

			got, err := event.FormatInCSV(parsed(tt.tmpl))
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// TestFeatureEvent_FormatInCSV_RowPassKeepsLines checks the fallback for a template with a control structure: the
// line breaks of the template stay, and a hostile value never makes a formula or a bare quote.
func TestFeatureEvent_FormatInCSV_RowPassKeepsLines(t *testing.T) {
	t.Parallel()

	tmpl := parsed("kind;user\n{{ if .Key }}{{ .Kind }};{{ .UserKey }}\n{{ end }}")

	got, err := rowEvent(formulaText, "YO").FormatInCSV(tmpl)
	require.NoError(t, err)
	assert.Equal(t, "kind;user\nfeature;'=1+1\n", string(got))
}

// TestFeatureEvent_FormatInCSV_Fuzz renders random hostile values (fixed seed) with four templates and reads the
// output back with encoding/csv: always the expected records and cells, never a formula cell.
func TestFeatureEvent_FormatInCSV_Fuzz(t *testing.T) {
	t.Parallel()

	const (
		cases  = 100_000
		maxLen = 8
	)

	alphabet := []string{"=", "+", "-", "@", ";", ",", "\"", "'", "\t", "\r", "\n", " ", "a", "1", "."}

	tests := []struct {
		name      string
		tmpl      string
		comma     rune
		wantRows  int
		wantCells int
	}{
		{name: "semicolon", tmpl: tmplSemicolon, comma: ';', wantRows: 1, wantCells: 3},
		{name: "quoted", tmpl: tmplQuoted, comma: ';', wantRows: 1, wantCells: 2},
		{name: "comma", tmpl: tmplComma, comma: ',', wantRows: 1, wantCells: 3},
		{name: "header", tmpl: tmplHeader, comma: ',', wantRows: 2, wantCells: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rng := rand.New(rand.NewPCG(7, 744))
			tmpl := parsed(tt.tmpl)

			word := func() string {
				var b strings.Builder

				for range rng.IntN(maxLen + 1) {
					b.WriteString(alphabet[rng.IntN(len(alphabet))])
				}

				return b.String()
			}

			for range cases {
				event := rowEvent(word(), "YO")
				event.Key = word()

				got, err := event.FormatInCSV(tmpl)
				require.NoError(t, err)

				assertRecords(t, string(got), tt.comma, tt.wantRows, tt.wantCells)
			}
		})
	}
}
