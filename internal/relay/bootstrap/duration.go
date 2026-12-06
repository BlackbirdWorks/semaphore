package bootstrap

import (
	"fmt"
	"strconv"
	"time"

	"github.com/invopop/jsonschema"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// durationPattern is the string form the loader accepts: units ns, us, µs, μs, ms, s, m, h, and at least one
// non-zero digit. It uses a lookahead, which JSON Schema (ECMA 262) allows.
const durationPattern = flagspec.DurationPattern

// Duration is a positive duration written as a string such as "60s" or "1m30s".
type Duration time.Duration

// UnmarshalYAML implements [yaml.Unmarshaler]. Only strings are accepted: a bare number is rejected.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.Tag != tagStr {
		return fmt.Errorf("%w: write it as a string such as \"60s\"", ErrInvalidDuration)
	}

	v, err := time.ParseDuration(node.Value)
	if err != nil || v <= 0 {
		return fmt.Errorf("%w: expected a positive duration such as \"60s\"", ErrInvalidDuration)
	}

	*d = Duration(v)

	return nil
}

// MarshalYAML implements [yaml.Marshaler].
func (d Duration) MarshalYAML() (any, error) { //nolint:unparam // yaml.Marshaler signature
	return d.String(), nil
}

// String gives whole seconds as "60s" and any other duration in the standard form.
func (d Duration) String() string {
	if d%Duration(time.Second) == 0 {
		return strconv.FormatInt(int64(time.Duration(d)/time.Second), 10) + "s"
	}

	return time.Duration(d).String()
}

// MarshalText implements [encoding.TextMarshaler].
func (d Duration) MarshalText() ([]byte, error) { //nolint:unparam // encoding.TextMarshaler signature
	return []byte(d.String()), nil
}

// JSONSchema describes the string form.
func (Duration) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		Type:        jsonString,
		Pattern:     durationPattern,
		Description: "Positive duration string, for example 60s or 1m30s. Zero and negative durations are rejected.",
	}
}

// retentionPattern is the string form of a [Retention]: a duration pattern without the non-zero digit rule, or 0.
const retentionPattern = `^(0|\+?(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|µs|μs|ms|s|m|h))+)$`

// Retention is a duration that may be zero, written as a string such as "720h" or "0s". Zero has a meaning of its
// own for the field (a retention of zero never prunes); a negative value is rejected.
type Retention Duration

// UnmarshalYAML implements [yaml.Unmarshaler]. Only strings are accepted: a bare number is rejected.
func (r *Retention) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.Tag != tagStr {
		return fmt.Errorf("%w: write it as a string such as \"720h\"", ErrInvalidDuration)
	}

	v, err := time.ParseDuration(node.Value)
	if err != nil || v < 0 {
		return fmt.Errorf("%w: expected zero or a positive duration such as \"720h\"", ErrInvalidDuration)
	}

	*r = Retention(v)

	return nil
}

// MarshalYAML implements [yaml.Marshaler].
func (r Retention) MarshalYAML() (any, error) {
	return Duration(r).MarshalYAML()
}

// MarshalText implements [encoding.TextMarshaler].
func (r Retention) MarshalText() ([]byte, error) {
	return Duration(r).MarshalText()
}

// JSONSchema describes the string form.
func (Retention) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		Type:        jsonString,
		Pattern:     retentionPattern,
		Description: "Duration string, for example 720h, or 0 for no limit. Negative durations are rejected.",
	}
}
