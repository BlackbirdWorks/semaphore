package flagspec

import (
	"errors"
	"time"

	"gopkg.in/yaml.v3"
)

// ErrInvalidDuration is the reason of a duration that is not a string such as "30s" above zero.
var ErrInvalidDuration = errors.New("expected a positive duration such as \"30s\"")

// DurationPattern is the string form of a [Duration]: units ns, us, µs, μs, ms, s, m, h, and at least one non-zero
// digit. It uses a lookahead, which JSON Schema (ECMA 262) allows.
const DurationPattern = `^\+?(?=.*[1-9])(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ns|us|µs|μs|ms|s|m|h))+$`

// Duration is a positive duration written as a string such as "30s" or "1m30s". A number is not a duration.
type Duration time.Duration

// UnmarshalYAML implements [yaml.Unmarshaler]: only a string that [time.ParseDuration] reads, above zero.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.Tag != tagStr {
		return ErrInvalidDuration
	}

	parsed, err := time.ParseDuration(node.Value)
	if err != nil || parsed <= 0 {
		return ErrInvalidDuration
	}

	*d = Duration(parsed)

	return nil
}

// MarshalText implements [encoding.TextMarshaler]: the form that [time.Duration] prints ("1m0s").
func (d Duration) MarshalText() ([]byte, error) {
	if d <= 0 {
		return nil, ErrInvalidDuration
	}

	return []byte(time.Duration(d).String()), nil
}

// Std is the standard duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }
