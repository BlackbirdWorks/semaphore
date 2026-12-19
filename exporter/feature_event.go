package exporter

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"text/template"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/csvfield"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// FeatureEventMetadata holds the metadata attached to a feature event.
type FeatureEventMetadata = map[string]any

// FeatureEvent represent an Event that we store in the data storage
//
//nolint:lll,govet // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped; fieldalignment: field order is the column order of the CSV and Parquet exports and the key order of the JSON export
type FeatureEvent struct {
	// Kind for a feature event is feature.
	// A feature event will only be generated if the trackEvents attribute of the flag is set to true.
	Kind string `example:"feature" json:"kind" parquet:"name=kind, type=BYTE_ARRAY, convertedtype=UTF8"`

	// ContextKind is the kind of context which generated an event. This will only be "anonymousUser" for events generated
	// on behalf of an anonymous user or the reserved word "user" for events generated on behalf of a non-anonymous user
	ContextKind string `example:"user" json:"contextKind,omitempty" parquet:"name=contextKind, type=BYTE_ARRAY, convertedtype=UTF8"`

	// UserKey The key of the user object used in a feature flag evaluation. Details for the user object used in a feature
	// flag evaluation as reported by the "feature" event are transmitted periodically with a separate index event.
	UserKey string `example:"94a25909-20d8-40cc-8500-fee99b569345" json:"userKey" parquet:"name=userKey, type=BYTE_ARRAY, convertedtype=UTF8"`

	// CreationDate When the feature flag was requested at Unix epoch time in milliseconds.
	CreationDate int64 `example:"1680246000011" json:"creationDate" parquet:"name=creationDate, type=INT64"`

	// Key of the feature flag requested.
	Key string `example:"my-feature-flag" json:"key" parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Variation  of the flag requested. Flag variation values can be "True", "False", "Default" or "SdkDefault"
	// depending on which value was taken during flag evaluation. "SdkDefault" is used when an error is detected and the
	// default value passed during the call to your variation is used.
	Variation string `example:"admin-variation" json:"variation" parquet:"name=variation, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Value of the feature flag returned by feature flag evaluation.
	Value any `json:"value" parquet:"name=value, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Default value is set to true if feature flag evaluation failed, in which case the value returned was the default
	// value passed to variation. If the default field is omitted, it is assumed to be false.
	Default bool `example:"false" json:"default" parquet:"name=default, type=BOOLEAN"`

	// Version contains the version of the flag. If the field is omitted for the flag in the configuration file
	// the default version will be 0.
	Version string `example:"v1.0.0" json:"version" parquet:"name=version, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Source indicates where the event was generated.
	// This is set to SERVER when the event was evaluated in the relay-proxy and PROVIDER_CACHE when it is evaluated from the cache.
	Source string `example:"SERVER" json:"source" parquet:"name=source, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Metadata are static information added in the providers to give context about the events generated.
	Metadata FeatureEventMetadata `json:"metadata,omitempty" parquet:"name=metadata, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

// FeatureEventParams is what [NewFeatureEvent] builds an event from: one evaluation of a flag.
type FeatureEventParams struct {
	// Context is the evaluation context; it gives the user key and the kind of the context.
	Context ffcontext.Context
	// Value is the value that the evaluation returned.
	Value any
	// Metadata is the metadata that the evaluation context carries for the exporters.
	Metadata FeatureEventMetadata
	FlagKey  string
	// Variation is the name of the variation that the evaluation returned.
	Variation string
	Version   string
	Source    string
	// Failed is true when the evaluation returned the default value of the caller.
	Failed bool
}

// NewFeatureEvent returns a feature event for an evaluation of a flag.
func NewFeatureEvent(params *FeatureEventParams) *FeatureEvent {
	contextKind := "user"
	if params.Context.IsAnonymous() {
		contextKind = "anonymousUser"
	}

	return &FeatureEvent{
		Kind:         "feature",
		ContextKind:  contextKind,
		UserKey:      params.Context.GetKey(),
		CreationDate: clock.Now().Unix(),
		Key:          params.FlagKey,
		Variation:    params.Variation,
		Value:        params.Value,
		Default:      params.Failed,
		Version:      params.Version,
		Source:       params.Source,
		Metadata:     params.Metadata,
	}
}

// GetKey returns the key of the event.
func (f *FeatureEvent) GetKey() string {
	return f.Key
}

// GetUserKey returns the user key of the event.
func (f *FeatureEvent) GetUserKey() string {
	return f.UserKey
}

// GetCreationDate returns the creationDate of the event.
func (f *FeatureEvent) GetCreationDate() int64 {
	return f.CreationDate
}

// FormatInCSV returns the feature event formatted as a CSV line using csvTemplate. Every value the template prints
// is made safe as cell content, the text of the template is written as it is (see csv_cell.go).
func (f *FeatureEvent) FormatInCSV(csvTemplate *template.Template) ([]byte, error) {
	if cellTemplate(csvTemplate) {
		return f.formatDefaultShape(csvTemplate)
	}

	out, err := renderCSV(csvTemplate, f.templateData())
	if err != nil {
		return nil, fmt.Errorf("format feature event CSV: %w", err)
	}

	return out, nil
}

// FormatInText returns the feature event rendered by the template with the raw values, as it is: no CSV rules apply.
// The log exporter uses it.
func (f *FeatureEvent) FormatInText(textTemplate *template.Template) ([]byte, error) {
	var buf bytes.Buffer

	err := textTemplate.Execute(&buf, f.templateData())
	if err != nil {
		return nil, fmt.Errorf("format feature event: %w", err)
	}

	return buf.Bytes(), nil
}

// FormatInJSON returns the feature event formatted as JSON.
func (f *FeatureEvent) FormatInJSON() ([]byte, error) {
	b, err := jsonv2.Marshal(f, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal feature event JSON: %w", err)
	}

	b = append(b, []byte("\n")...)

	return b, nil
}

// ConvertValueForParquet converts the value of the event to a string to be stored in a parquet file: its JSON text. A
// nil value (a client can send a value of null) is the text null.
func (f *FeatureEvent) ConvertValueForParquet() (string, error) {
	b, err := jsonv2.Marshal(f.Value, jsonkit.Wire())
	if err != nil {
		return "", fmt.Errorf("marshal feature event value for parquet: %w", err)
	}

	return string(b), nil
}

// formatDefaultShape renders a template of the shape of the default one (see cellTemplate): every field is its own
// safe cell. It is the fast form of the general path, with the same result.
func (f *FeatureEvent) formatDefaultShape(csvTemplate *template.Template) ([]byte, error) {
	var buf bytes.Buffer

	formattedDate := time.Unix(f.GetCreationDate(), 0).UTC().Format(time.RFC3339)

	err := csvTemplate.Execute(&buf, struct {
		FeatureEvent

		Kind, ContextKind, UserKey, Key, Variation, Version, Source string
		Value, Metadata                                             any
		FormattedDate                                               string
	}{
		FeatureEvent:  *f,
		Kind:          csvfield.Field(f.Kind),
		ContextKind:   csvfield.Field(f.ContextKind),
		UserKey:       csvfield.Field(f.UserKey),
		Key:           csvfield.Field(f.Key),
		Variation:     csvfield.Field(f.Variation),
		Version:       csvfield.Field(f.Version),
		Source:        csvfield.Field(f.Source),
		Value:         csvCell(f.Value),
		Metadata:      csvCell(f.Metadata),
		FormattedDate: formattedDate,
	})
	if err != nil {
		return nil, fmt.Errorf("format feature event CSV: %w", err)
	}

	return buf.Bytes(), nil
}

// templateData is the data of the templates: the event and its FormattedDate.
func (f *FeatureEvent) templateData() any {
	return struct {
		FeatureEvent

		FormattedDate string
	}{FeatureEvent: *f, FormattedDate: time.Unix(f.GetCreationDate(), 0).UTC().Format(time.RFC3339)}
}
