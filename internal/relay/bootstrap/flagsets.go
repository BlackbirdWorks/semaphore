package bootstrap

import (
	"encoding/json/v2"
	"fmt"
	"log/slog"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// FlagSets names where the flag set files live and how often to look. The relay finds the flag set files itself, reads
// the flag files and segments files they name, and computes what it serves
// (see docs/userguide/relay-proxy/flag-sources.md).
type FlagSets struct {
	// PollInterval is the time between two looks at the sources.
	PollInterval *Duration `json:"pollInterval,omitempty" validate:"-" yaml:"pollInterval,omitempty"`
	// Jitter spreads the poll interval by this fraction (0.1 is plus or minus 10 percent).
	Jitter *float64 `json:"jitter,omitempty" jsonschema:"minimum=0,exclusiveMaximum=1,default=0.1" yaml:"jitter,omitempty"`

	// MaxObjects is the largest number of objects (flag set files, flag files and segments files) that one source reads
	// in a look: the budget of each source. A source over its budget (or over 1 GiB) is left as it is for that look, and
	// the other sources go on.
	MaxObjects *int `json:"maxObjects,omitempty" jsonschema:"minimum=1,default=20000" yaml:"maxObjects,omitempty"`

	// EventAccelerator makes the relay look at the sources as soon as an S3 notification says that something changed;
	// it is off when absent. The polling at pollInterval stays, whatever the queue does.
	EventAccelerator *EventAccelerator `json:"eventAccelerator,omitzero" yaml:"eventAccelerator,omitempty"`
	// Sources are the places to look: a connection and a key prefix. Every YAML or JSON object below a prefix is a
	// flag set file.
	Sources []FlagSetSource `json:"sources" validate:"-" yaml:"sources"`
}

// DefaultFlagSet is the flag set that the bootstrap file defines itself, named `default`: the plain form for one bucket
// of flag files, with no flag set file. It is built like a flag set file, and a flag set file may not take its name.
type DefaultFlagSet struct {
	// Sources are the flag files of the flag set: each entry is one object (key) or every object below a prefix. A
	// later file wins on a duplicate flag key.
	Sources []FlagEntry `json:"sources" validate:"-" yaml:"sources"`
	// Segments are the segments files of the flag set, with the same entry shape.
	Segments []FlagEntry `json:"segments,omitempty" validate:"-" yaml:"segments,omitempty"`
	// APIKeys are the keys of the clients of the flag set; with none the flag set is public.
	APIKeys []string `json:"apiKeys,omitempty" validate:"-" yaml:"apiKeys,omitempty"`
}

// plainDefaultFlagSet breaks recursion when marshaling a redacted [DefaultFlagSet].
type plainDefaultFlagSet DefaultFlagSet

// FlagEntry is one line of the sources or segments of the default flag set: one object or every object below a prefix
// of a connection.
type FlagEntry struct {
	// Connection names a connection of type s3, file, googleStorage, azureBlobStorage, kubernetesConfigMap, mongodb,
	// postgresql, dynamodb, http, github, gitlab or bitbucket.
	Connection string `json:"connection" validate:"-" yaml:"connection"`
	// Key is the key of one object.
	Key string `json:"key,omitempty" validate:"-" yaml:"key,omitempty"`
	// Prefix names a directory: every object below it is used, in key order. An http, github, gitlab, bitbucket,
	// kubernetesConfigMap, mongodb, postgresql or dynamodb connection cannot be listed.
	Prefix string `json:"prefix,omitempty" validate:"-" yaml:"prefix,omitempty"`
}

// FlagSetSource is one place that holds flag set files.
type FlagSetSource struct {
	// Connection names a connection of type s3, file, googleStorage, azureBlobStorage, kubernetesConfigMap, http, github,
	// gitlab or bitbucket.
	Connection string `json:"connection" validate:"-" yaml:"connection"`
	// Prefix is a key prefix (a directory below the root of a file connection). Empty means the whole connection. An
	// http, github, gitlab, bitbucket or kubernetesConfigMap connection cannot be listed: it takes key instead.
	Prefix string `json:"prefix,omitempty" validate:"-" yaml:"prefix,omitempty"`
	// Key is the path of one flag set file below the url of an http connection, or in the repository of a github,
	// gitlab or bitbucket connection, or the data key of a kubernetesConfigMap connection (none of them can be listed).
	// Only those take it.
	Key string `json:"key,omitempty" validate:"-" yaml:"key,omitempty"`
}

// EventAccelerator is the optional notification of a change in a source: S3 sends an event notification to an SNS topic
// or straight to an SQS queue, and the queue is read here.
type EventAccelerator struct {
	// MinInterval is the window in which the notifications of a burst are one request, and the shortest time between
	// two requests it makes. Default 10s, from 1s to 1h.
	MinInterval *Duration `json:"minInterval,omitempty" validate:"-" yaml:"minInterval,omitempty"`
	// Connection names an sqs connection that sets queueUrl: the queue of this replica.
	Connection string `json:"connection" validate:"-" yaml:"connection"`
}

// MarshalYAML implements [yaml.Marshaler] with APIKeys redacted.
func (d DefaultFlagSet) MarshalYAML() (any, error) { //nolint:unparam // yaml.Marshaler signature
	return d.redacted(), nil
}

// MarshalJSON implements [json.Marshaler] with APIKeys redacted.
func (d DefaultFlagSet) MarshalJSON() ([]byte, error) {
	out, err := json.Marshal(d.redacted(), jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal default flag set: %w", err)
	}

	return out, nil
}

// String implements [fmt.Stringer] without exposing APIKeys.
func (d DefaultFlagSet) String() string {
	return fmt.Sprintf("DefaultFlagSet{sources=%d segments=%d apiKeys=%d}",
		len(d.Sources), len(d.Segments), len(d.APIKeys))
}

// GoString implements [fmt.GoStringer] without exposing APIKeys.
func (d DefaultFlagSet) GoString() string { return d.String() }

// Format implements [fmt.Formatter] so no verb prints APIKeys.
//
//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
func (d DefaultFlagSet) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(d.String())) }

// LogValue implements [slog.LogValuer] without exposing APIKeys.
func (d DefaultFlagSet) LogValue() slog.Value { return slog.StringValue(d.String()) }

func (d DefaultFlagSet) redacted() plainDefaultFlagSet {
	out := plainDefaultFlagSet(d)
	if len(d.APIKeys) > 0 {
		out.APIKeys = make([]string, len(d.APIKeys))
		for i := range out.APIKeys {
			out.APIKeys[i] = RedactedValue
		}
	}

	return out
}

// HasFlagSources tells that the file names a place to read flags from: flagSets.sources or flags.sources.
func (c *Config) HasFlagSources() bool {
	return (c.FlagSets != nil && len(c.FlagSets.Sources) > 0) || (c.Flags != nil && len(c.Flags.Sources) > 0)
}
