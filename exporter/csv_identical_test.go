package exporter_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// csvTemplates are the templates the CSV tests run: one with every field and the formatted date, one without the
// formatted date, one with a method of the event and one that fails.
func csvTemplates(fields string) map[string]string {
	return map[string]string{
		"all":     fields + `;{{ .FormattedDate}}`,
		"no-date": fields,
		"method":  `{{ .GetKey}};{{ .GetUserKey}};{{ .GetCreationDate}};{{ .FormattedDate}}`,
		"missing": `{{ .NoSuchField}}`,
	}
}

var csvAlphabet = []string{"", "a", "b,c", `q"uote`, "new\nline", "tab\t", "é世", `\`, "{{x}}", " "}

func randomText(rng *rand.Rand) string {
	return csvAlphabet[rng.IntN(len(csvAlphabet))] + csvAlphabet[rng.IntN(len(csvAlphabet))]
}

func randomSeconds(rng *rand.Rand) int64 {
	switch rng.IntN(5) {
	case 0:
		return 0
	case 1:
		return -rng.Int64N(1 << 31)
	case 2:
		return 1 << 40
	default:
		return rng.Int64N(1 << 32)
	}
}

// referenceCSV is the answer of the formatter as it was before the formatted date became lazy: the event copied by
// value into a struct with the date as a field.
func referenceCSV(tmpl *template.Template, data any) ([]byte, error) {
	var buf bytes.Buffer

	if err := tmpl.Execute(&buf, data); err != nil {
		return nil, fmt.Errorf("reference: %w", err)
	}

	return buf.Bytes(), nil
}

func formattedDate(seconds int64) string {
	return time.Unix(seconds, 0).UTC().Format(time.RFC3339)
}

// TestFormatInCSV_identicalToCopy: the CSV of feature, tracking and usage events is byte for byte what the copy of
// the event with its formatted date as a field gave, for random events and every kind of template.
func TestFormatInCSV_identicalToCopy(t *testing.T) {
	t.Parallel()

	featureFields := `{{ .Kind}},{{ .ContextKind}},{{ .UserKey}},{{ .CreationDate}},{{ .Key}},{{ .Variation}},` +
		`{{ .Value}},{{ .Default}},{{ .Version}},{{ .Source}}`
	trackingFields := `{{ .Kind}},{{ .ContextKind}},{{ .UserKey}},{{ .CreationDate}},{{ .Key}},` +
		`{{ .EvaluationContext}},{{ .TrackingDetails}}`
	usageFields := `{{ .Kind}},{{ .FlagSet}},{{ .Key}},{{ .Count}},{{ .LastUsed}},{{ .WindowStart}},{{ .WindowEnd}},` +
		`{{ .CreationDate}}`

	kinds := []struct {
		fields string
		name   string
		build  func(rng *rand.Rand) (exporter.ExportableEvent, any)
	}{
		{name: "feature", fields: featureFields, build: func(rng *rand.Rand) (exporter.ExportableEvent, any) {
			event := &exporter.FeatureEvent{
				Kind: randomText(rng), ContextKind: randomText(rng), UserKey: randomText(rng),
				CreationDate: randomSeconds(rng), Key: randomText(rng), Variation: randomText(rng),
				Value: randomText(rng), Default: rng.IntN(2) == 0, Version: randomText(rng), Source: randomText(rng),
			}

			return event, struct {
				exporter.FeatureEvent

				FormattedDate string
			}{FeatureEvent: *event, FormattedDate: formattedDate(event.CreationDate)}
		}},
		{name: "tracking", fields: trackingFields, build: func(rng *rand.Rand) (exporter.ExportableEvent, any) {
			event := &exporter.TrackingEvent{
				Kind: randomText(rng), ContextKind: randomText(rng), UserKey: randomText(rng),
				CreationDate: randomSeconds(rng), Key: randomText(rng),
				EvaluationContext: map[string]any{randomText(rng): randomText(rng)},
				TrackingDetails:   exporter.TrackingEventDetails{randomText(rng): rng.IntN(9)},
			}

			return event, struct {
				exporter.TrackingEvent

				FormattedDate string
			}{TrackingEvent: *event, FormattedDate: formattedDate(event.CreationDate)}
		}},
		{name: "usage", fields: usageFields, build: func(rng *rand.Rand) (exporter.ExportableEvent, any) {
			event := &exporter.UsageEvent{
				Kind: randomText(rng), FlagSet: randomText(rng), Key: randomText(rng), Count: rng.Int64N(99),
				LastUsed: randomText(rng), WindowStart: randomText(rng), WindowEnd: randomText(rng),
				CreationDate: randomSeconds(rng),
			}

			return event, struct {
				*exporter.UsageEvent

				FormattedDate string
			}{UsageEvent: event, FormattedDate: formattedDate(event.CreationDate)}
		}},
	}

	for _, kind := range kinds {
		for name, text := range csvTemplates(kind.fields) {
			t.Run(kind.name+"/"+name, func(t *testing.T) {
				t.Parallel()

				tmpl := template.Must(template.New(name).Parse(text))
				rng := rand.New(rand.NewPCG(7, uint64(len(kind.name)+len(name))))

				for i := range 200 {
					event, reference := kind.build(rng)

					want, wantErr := referenceCSV(tmpl, reference)
					got, err := event.FormatInCSV(tmpl)

					if name == "method" && kind.name != "usage" {
						// the copy of the event could not call the methods of the event (they have a pointer receiver),
						// which the template check of the relay accepts: they now work, with the answer of the event
						require.NoError(t, err, "event %d", i)
						assert.Equal(t, event.GetKey()+";"+event.GetUserKey()+";"+strconv.FormatInt(event.GetCreationDate(), 10)+
							";"+formattedDate(event.GetCreationDate()), string(got), "event %d", i)

						continue
					}

					if wantErr != nil {
						require.Error(t, err, "event %d", i)

						continue
					}

					require.NoError(t, err, "event %d", i)
					assert.Equal(t, string(want), string(got), "event %d", i)
				}
			})
		}
	}
}
