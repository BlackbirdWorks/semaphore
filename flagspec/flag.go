package flagspec

import "github.com/blackbirdworks/semaphore/pkgs/utctime"

// Flags is a flag file: flag name to flag. It has no header.
type Flags map[string]Flag

// Flag is one flag of a flag file.
type Flag struct { //nolint:govet // fieldalignment: the field order is the wire order
	TrackEvents      *bool            `json:"trackEvents,omitempty"      yaml:"trackEvents,omitempty"`
	Disable          *bool            `json:"disable,omitempty"          yaml:"disable,omitempty"`
	Version          *string          `json:"version,omitzero"           yaml:"version,omitempty"`
	Converter        *string          `json:"converter,omitzero"         yaml:"converter,omitempty"`
	Variations       map[string]any   `json:"variations,omitempty"       yaml:"variations,omitempty"`
	Targeting        []Rule           `json:"targeting,omitempty"        yaml:"targeting,omitempty"`
	BucketingKey     *string          `json:"bucketingKey,omitzero"      yaml:"bucketingKey,omitempty"`
	DefaultRule      *Rule            `json:"defaultRule,omitzero"       yaml:"defaultRule,omitempty"`
	ScheduledRollout []ScheduledStep  `json:"scheduledRollout,omitempty" yaml:"scheduledRollout,omitempty"`
	Experimentation  *Experimentation `json:"experimentation,omitzero"   yaml:"experimentation,omitempty"`
	Metadata         map[string]any   `json:"metadata,omitempty"         yaml:"metadata,omitempty"`
	SpanAttributes   *SpanAttributes  `json:"spanAttributes,omitzero"    yaml:"spanAttributes,omitempty"`
}

// SpanAttributes are the entries that a flag adds to what the bootstrap configuration puts on the evaluation spans of
// the flag. A flag only adds: it can not remove an entry of the bootstrap. Credential headers (authorization,
// cookie, x-api-key, the token headers and the others of the built-in list) are refused, and so are the headers that
// the operator refuses in the bootstrap, wildcards and names that are not HTTP header names; a flag that names one is
// invalid.
type SpanAttributes struct {
	// RequestHeaders are request headers; each goes on the span as http.request.header.<lowercase name>.
	RequestHeaders []string `json:"requestHeaders,omitempty" yaml:"requestHeaders,omitempty"`
	// FlagMetadata are keys of the metadata of the flag; each goes on the span as flagEvaluation.metadata.<key> when
	// its value is a string, a boolean or a number.
	FlagMetadata []string `json:"flagMetadata,omitempty" yaml:"flagMetadata,omitempty"`
}

// ScheduledStep updates fields of a flag at a date. The flag fields are the optional fields of Flag that the
// engine allows in a step (a nested scheduledRollout is not part of the format).
type ScheduledStep struct { //nolint:govet // fieldalignment: the field order is the wire order
	Date            *utctime.Time    `json:"date,omitempty"           yaml:"date,omitempty"`
	TrackEvents     *bool            `json:"trackEvents,omitempty"    yaml:"trackEvents,omitempty"`
	Disable         *bool            `json:"disable,omitempty"        yaml:"disable,omitempty"`
	Version         *string          `json:"version,omitzero"         yaml:"version,omitempty"`
	Variations      map[string]any   `json:"variations,omitempty"     yaml:"variations,omitempty"`
	Targeting       []Rule           `json:"targeting,omitempty"      yaml:"targeting,omitempty"`
	BucketingKey    *string          `json:"bucketingKey,omitzero"    yaml:"bucketingKey,omitempty"`
	DefaultRule     *Rule            `json:"defaultRule,omitzero"     yaml:"defaultRule,omitempty"`
	Experimentation *Experimentation `json:"experimentation,omitzero" yaml:"experimentation,omitempty"`
	Metadata        map[string]any   `json:"metadata,omitempty"       yaml:"metadata,omitempty"`
}

// Experimentation limits a flag to a time window.
type Experimentation struct {
	Start *utctime.Time `json:"start,omitempty" yaml:"start,omitempty"`
	End   *utctime.Time `json:"end,omitempty"   yaml:"end,omitempty"`
}
