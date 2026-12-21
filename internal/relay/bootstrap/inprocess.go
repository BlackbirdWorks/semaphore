package bootstrap

import (
	"fmt"

	"github.com/invopop/jsonschema"
	"gopkg.in/yaml.v3"
)

// Paths and ceilings of server.inProcessEvaluation.
const (
	pathInlinedIDs       = "server.inProcessEvaluation.maxInlinedSegmentSize.ids"
	pathInlinedBytes     = "server.inProcessEvaluation.maxInlinedSegmentSize.bytes"
	pathInlinedFlagBytes = "server.inProcessEvaluation.maxInlinedFlagBytes"
	pathInlinedSetBytes  = "server.inProcessEvaluation.maxInlinedFlagSetBytes"

	// MaxInlinedSegmentIDsCeiling is the largest value of maxInlinedSegmentSize.ids.
	MaxInlinedSegmentIDsCeiling = 10000
	// MaxInlinedSegmentBytesCeiling is the largest value of maxInlinedSegmentSize.bytes: 1 MiB.
	MaxInlinedSegmentBytesCeiling = 1 << 20
	// MaxInlinedFlagBytesCeiling is the largest value of maxInlinedFlagBytes: 4 MiB.
	MaxInlinedFlagBytesCeiling = 4 << 20
	// MaxInlinedFlagSetBytesCeiling is the largest value of maxInlinedFlagSetBytes: 64 MiB.
	MaxInlinedFlagSetBytesCeiling = 64 << 20

	inProcessObjectDef = "InProcessObject"
)

// InProcess is server.inProcessEvaluation: a boolean (true serves the route with the default bounds), or an
// object that also sets the bounds of the segments that the configuration answer writes into the rules of a flag.
type InProcess struct {
	// MaxInlinedSegmentSize bounds one segment that is written into the rules: above either bound the flags that use
	// the segment are served disabled to in-process clients and evaluated by the relay.
	MaxInlinedSegmentSize *SegmentSize `json:"maxInlinedSegmentSize,omitzero" validate:"-" yaml:"maxInlinedSegmentSize"`
	// MaxInlinedFlagBytes is the most bytes that the segments of one flag write into its rules, over all its rules and
	// all the uses of its segments. Default 256KiB, at most 4MiB.
	MaxInlinedFlagBytes *ByteSize `json:"maxInlinedFlagBytes,omitempty" validate:"-" yaml:"maxInlinedFlagBytes,omitempty" jsonschema_description:"The most bytes that the segments of one flag write into its rules. From one byte up to 4MiB; default 256KiB."`
	// MaxInlinedFlagSetBytes is the most bytes that the segments of all the flags of one flag set write into their
	// rules. Past it the remaining flags (in the order of their keys) are served disabled to in-process clients and
	// evaluated by the relay. Default 8MiB, at least one byte, at most 64MiB.
	MaxInlinedFlagSetBytes *ByteSize `json:"maxInlinedFlagSetBytes,omitempty" validate:"-" yaml:"maxInlinedFlagSetBytes,omitempty" jsonschema_description:"The most bytes that the segments of all the flags of one flag set write into their rules. From one byte up to 64MiB; default 8MiB."`
	// Enabled serves POST /v1/flag/configuration, which hands the flag configuration, with its targeting rules, to the
	// in-process providers of GO Feature Flag. It is not part of OFREP. Default false: no route.
	Enabled bool `json:"enabled,omitzero" validate:"-" yaml:"enabled,omitempty"`
}

// InProcessObject is the object form of [InProcess], for the schema.
type InProcessObject InProcess

// SegmentSize is the bound of one segment that is written into the rules of a flag.
type SegmentSize struct {
	// IDs is the most ids of one segment. Default 1000, at least 1, at most 10000.
	IDs *int `json:"ids,omitempty" validate:"-" yaml:"ids,omitempty" jsonschema:"minimum=1,maximum=10000"`
	// Bytes is the most bytes of the ids of one segment. Default 64KiB, at least one byte, at most 1MiB.
	Bytes *ByteSize `json:"bytes,omitempty" validate:"-" yaml:"bytes,omitempty" jsonschema_description:"The most bytes of the ids of one segment. From one byte up to 1MiB; default 64KiB."`
}

// UnmarshalYAML implements [yaml.Unmarshaler]: a boolean, or an object. The bootstrap file is read as YAML (JSON is
// YAML), so this is the one place that reads both forms; a TOML bootstrap file does not exist.
func (setting *InProcess) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		var enabled bool

		err := node.Decode(&enabled)
		if err != nil || node.Tag != tagBool {
			return fmt.Errorf("%w: expected a boolean or an object", ErrInvalidValue)
		}

		*setting = InProcess{Enabled: enabled}

		return nil
	}

	var object InProcessObject

	err := node.Decode(&object)
	if err != nil {
		return fmt.Errorf("%w: expected a boolean or an object: %w", ErrInvalidValue, err)
	}

	*setting = InProcess(object)

	return nil
}

// JSONSchema is a boolean or the object.
func (InProcess) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{OneOf: []*jsonschema.Schema{
		{Type: "boolean"},
		{Ref: "#/$defs/" + inProcessObjectDef},
	}}
}

// inProcessEvaluation checks the bounds of the segments that are written into the rules.
func (v *validator) inProcessEvaluation(setting *InProcess) {
	if size := setting.MaxInlinedSegmentSize; size != nil {
		if size.IDs != nil && (*size.IDs < 1 || *size.IDs > MaxInlinedSegmentIDsCeiling) {
			v.failf(pathInlinedIDs, ErrInvalidValue, "expected a number from 1 up to %d", MaxInlinedSegmentIDsCeiling)
		}

		if size.Bytes != nil && (*size.Bytes < 1 || *size.Bytes > MaxInlinedSegmentBytesCeiling) {
			v.failf(pathInlinedBytes, ErrInvalidValue,
				"expected a size from one byte (room for one id) up to 1MiB, such as \"64KiB\"")
		}
	}

	flag := setting.MaxInlinedFlagBytes
	if flag != nil && (*flag < 1 || *flag > MaxInlinedFlagBytesCeiling) {
		v.failf(pathInlinedFlagBytes, ErrInvalidValue, "expected a size from one byte up to 4MiB, such as \"256KiB\"")
	}

	flagSet := setting.MaxInlinedFlagSetBytes
	if flagSet != nil && (*flagSet < 1 || *flagSet > MaxInlinedFlagSetBytesCeiling) {
		v.failf(pathInlinedSetBytes, ErrInvalidValue, "expected a size from one byte up to 64MiB, such as \"8MiB\"")
	}
}
