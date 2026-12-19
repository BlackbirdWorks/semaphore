package exporter_test

import (
	"reflect"
	"strings"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// semicolonPair is a value with the separator of the default templates.
const semicolonPair = "a;b"

// TestFeatureEvent_FormatInCSV_NonStringCells checks that a value that is not a string is rendered to its text and
// then made safe: no cell starts a row, a formula or an unquoted delimiter.
func TestFeatureEvent_FormatInCSV_NonStringCells(t *testing.T) {
	t.Parallel()

	const (
		valueTmpl    = "{{ .Value }}\n"
		metadataTmpl = "{{ .Metadata }}\n"
	)

	tests := []struct {
		value    any
		metadata exporter.FeatureEventMetadata
		name     string
		tmpl     string
		want     string
	}{
		{
			name:  "map value with newline",
			value: map[string]any{"a": "x\nrow=1;"},
			tmpl:  valueTmpl,
			want:  "\"map[a:x row=1;]\"\n",
		},
		{
			name:  "map value with carriage return",
			value: map[string]any{"a": "x\ry"},
			tmpl:  valueTmpl,
			want:  "map[a:x y]\n",
		},
		{
			name:  "map value with separator",
			value: map[string]any{"a": "1;2"},
			tmpl:  valueTmpl,
			want:  "\"map[a:1;2]\"\n",
		},
		{
			name:  "map value with quote",
			value: map[string]any{"a": `"q"`},
			tmpl:  valueTmpl,
			want:  "\"map[a:\"\"q\"\"]\"\n",
		},
		{
			name:  "nested map",
			value: map[string]any{"a": map[string]any{"b": "x\ny"}},
			tmpl:  valueTmpl,
			want:  "map[a:map[b:x y]]\n",
		},
		{name: "slice value", value: []any{semicolonPair, "c\nd"}, tmpl: valueTmpl, want: "\"[a;b c d]\"\n"},
		{name: "string value formula", value: formulaText, tmpl: valueTmpl, want: "'=1+1\n"},
		{name: "number stays plain", value: -1, tmpl: valueTmpl, want: "-1\n"},
		{name: "float stays plain", value: -1.5, tmpl: valueTmpl, want: "-1.5\n"},
		{name: "bool stays plain", value: true, tmpl: valueTmpl, want: "true\n"},
		{name: "string number is text", value: "-1", tmpl: valueTmpl, want: "'-1\n"},
		{
			name:     "metadata with newline",
			metadata: map[string]any{"k": "=1\nz"},
			tmpl:     metadataTmpl,
			want:     "map[k:=1 z]\n",
		},
		{
			name:     "metadata with separator",
			metadata: map[string]any{"k": semicolonPair},
			tmpl:     metadataTmpl,
			want:     "\"map[k:a;b]\"\n",
		},
		{
			name:  "custom template",
			value: map[string]any{"a": "x\ny"},
			tmpl:  "{{ .Key }},{{ .Value }}\n",
			want:  "k,map[a:x y]\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := &exporter.FeatureEvent{
				Kind:         kindFeature,
				ContextKind:  contextKindUser,
				UserKey:      "u",
				CreationDate: 1,
				Key:          "k",
				Variation:    "v",
				Value:        tt.value,
				Default:      false,
				Version:      "1",
				Source:       "relay",
				Metadata:     tt.metadata,
			}

			got, err := event.FormatInCSV(template.Must(template.New("t").Parse(tt.tmpl)))
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// TestTrackingEvent_FormatInCSV_MapCells checks the evaluation context and the tracking details.
func TestTrackingEvent_FormatInCSV_MapCells(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		tmpl string
		want string
	}{
		{name: "evaluation context", tmpl: "{{ .EvaluationContext }}\n", want: "map[k:=1 z]\n"},
		{name: "tracking details", tmpl: "{{ .TrackingDetails }}\n", want: "\"map[d:a;b]\"\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := &exporter.TrackingEvent{
				Kind: kindTracking, ContextKind: contextKindUser, UserKey: "u", CreationDate: 1,
				Key:               "k",
				EvaluationContext: map[string]any{"k": "=1\nz"},
				TrackingDetails:   map[string]any{"d": semicolonPair},
			}

			got, err := event.FormatInCSV(template.Must(template.New("t").Parse(tt.tmpl)))
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// TestFormatInCSV_EveryFieldIsSafe fills every exported field of every event kind with a hostile value and renders a
// template that names all of them: a field added later that the CSV path misses fails here.
func TestFormatInCSV_EveryFieldIsSafe(t *testing.T) {
	t.Parallel()

	const hostile = "=x\nrow=1;"

	tests := []struct {
		typ  reflect.Type
		name string
	}{
		{name: kindFeature, typ: reflect.TypeFor[exporter.FeatureEvent]()},
		{name: kindTracking, typ: reflect.TypeFor[exporter.TrackingEvent]()},
		{name: "usage", typ: reflect.TypeFor[exporter.UsageEvent]()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ptr := reflect.New(tt.typ)
			event, ok := reflect.TypeAssert[exporter.ExportableEvent](ptr)
			require.True(t, ok)

			elem := ptr.Elem()

			var names []string

			for i := range elem.NumField() {
				field := elem.Field(i)
				names = append(names, "{{ ."+elem.Type().Field(i).Name+" }}")

				if field.Kind() == reflect.String {
					field.SetString(hostile)
				}

				if field.Kind() == reflect.Interface || field.Kind() == reflect.Map {
					field.Set(reflect.ValueOf(map[string]any{"a": hostile}))
				}
			}

			tmpl := template.Must(template.New("t").Parse(strings.Join(names, ";") + "\n"))

			got, err := event.FormatInCSV(tmpl)
			require.NoError(t, err)

			assert.Equal(t, 1, strings.Count(string(got), "\n"), "one row: %q", got)
			assert.NotContains(t, string(got), "\r")
			assert.NotContains(t, string(got), ";="+"x", "no cell starts a formula")
		})
	}
}
