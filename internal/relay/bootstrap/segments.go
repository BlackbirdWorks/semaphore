package bootstrap

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The defaults of the segment resolver and of the segment stores. They are the defaults of
// modules/core/segment/resolver and of the segment providers (a test pins them).
const (
	DefaultSegmentTTL             = 30 * time.Second
	DefaultSegmentNegativeTTL     = 5 * time.Second
	DefaultSegmentMaxEntries      = 10000
	DefaultSegmentShards          = 16
	DefaultSegmentBreakerFailures = 5
	DefaultSegmentBreakerCooldown = 10 * time.Second
	DefaultSegmentCallTimeout     = 2 * time.Second
	DefaultSegmentMaxOverdue      = 8
	DefaultSegmentMaxIDBytes      = 512
	DefaultSegmentShutdownGrace   = 5 * time.Second
	DefaultLookupTimeout          = 100 * time.Millisecond
	DefaultSegmentKeyPrefix       = "semaphore:segment:"
)

// Normalization of the ids of a lookup.
const (
	NormalizeNone      = "none"
	NormalizeTrimLower = "trimLower"
)

// Segments configures the process-level settings of the segment stores. The segment definitions are in segments
// files that the flag set files name, not in this file.
type Segments struct {
	// WaitForStores makes /readyz wait for the first dial outcome (connected or failed) of every segment store that the
	// served generation needs. Default true. False makes the relay ready as soon as a generation is applied.
	WaitForStores *bool `json:"waitForStores,omitempty" validate:"-" yaml:"waitForStores,omitempty"`
	// LRU is the cache of the lookup segments: the settings of every segment, or off for no cache. A segments file
	// can override it for one segment (see flagspec.SegmentLRU).
	LRU      SegmentsLRU     `json:"lru,omitzero"      yaml:"lru"`
	Resolver SegmentResolver `json:"resolver,omitzero" yaml:"resolver"`
}

// The words of segments.lru, and of the lru of a segment.
const (
	lruOff = "off"
	lruOn  = "on"
)

// ErrInvalidSegmentsLRU is wrapped by the error of a segments.lru that is neither off nor a mapping.
var ErrInvalidSegmentsLRU = errors.New("invalid segments.lru: write off, on, true, false or a mapping of settings")

// SegmentsLRU is segments.lru: `off` for no cache, or the settings of the cache of every lookup segment. An unset
// value takes the default. Written as a mapping it is a live cache; `on` and `true` are the same as the defaults.
type SegmentsLRU struct {
	// TTL is how long a member is cached. Default 30s.
	TTL *Duration `json:"ttl,omitempty" validate:"-" yaml:"ttl,omitempty"`
	// NegativeTTL is how long a non-member is cached. Default 5s.
	NegativeTTL *Duration `json:"negativeTtl,omitempty" validate:"-" yaml:"negativeTtl,omitempty"`
	// MaxEntries bounds the cache of a segment. Default 10000.
	MaxEntries *int `json:"maxEntries,omitempty" validate:"omitempty,min=1" yaml:"maxEntries,omitempty"`
	// Shards is the number of locks of the cache. Default 16.
	Shards *int `json:"shards,omitempty" validate:"omitempty,min=1" yaml:"shards,omitempty"`
	// Off turns the cache off for every segment that does not give an lru mapping of its own.
	Off bool `json:"-" validate:"-" yaml:"-"`
}

// segmentsLRUFields has the keys of the mapping form and no method, so decoding it does not call UnmarshalYAML again.
type segmentsLRUFields SegmentsLRU

// UnmarshalYAML implements [yaml.Unmarshaler]: off or false, on or true, or a mapping.
func (l *SegmentsLRU) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.MappingNode {
		var fields segmentsLRUFields

		err := node.Decode(&fields)
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		*l = SegmentsLRU(fields)

		return nil
	}

	switch {
	case node.Kind != yaml.ScalarNode:
		return ErrInvalidSegmentsLRU
	case node.Tag == tagStr && node.Value == lruOff, node.Tag == tagBool && !boolOf(node):
		*l = SegmentsLRU{Off: true}

		return nil
	case node.Tag == tagStr && node.Value == lruOn, node.Tag == tagBool:
		*l = SegmentsLRU{}

		return nil
	}

	return ErrInvalidSegmentsLRU
}

func boolOf(node *yaml.Node) bool {
	var value bool

	return node.Decode(&value) == nil && value
}

// MarshalYAML implements [yaml.Marshaler]: off, or the mapping.
func (l SegmentsLRU) MarshalYAML() (any, error) {
	if l.Off {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: tagStr, Value: lruOff}, nil
	}

	var node yaml.Node

	err := node.Encode(segmentsLRUFields(l))
	if err != nil {
		return nil, fmt.Errorf("encode segments.lru: %w", err)
	}

	return &node, nil
}

// MarshalJSON implements [json.Marshaler]: "off", or the object.
func (l SegmentsLRU) MarshalJSON() ([]byte, error) {
	var out []byte

	var err error
	if l.Off {
		out, err = jsonv2.Marshal(lruOff, jsonkit.Wire())
	} else {
		out, err = jsonv2.Marshal(segmentsLRUFields(l), jsonkit.Wire())
	}

	if err != nil {
		return nil, fmt.Errorf("marshal segments.lru: %w", err)
	}

	return out, nil
}

// SegmentResolver is the settings of the resolver that sits in front of the stores.
type SegmentResolver struct {
	// CallTimeout bounds the shared call to a store. Default 2s.
	CallTimeout *Duration `json:"callTimeout,omitempty" validate:"-" yaml:"callTimeout,omitempty"`
	// ShutdownGrace bounds how long the old resolver may take to stop after a reload. Default 5s.
	ShutdownGrace *Duration `json:"shutdownGrace,omitempty" validate:"-" yaml:"shutdownGrace,omitempty"`
	// MaxOverdue is the number of overdue store calls from which no new call starts. Default 8.
	MaxOverdue *int `json:"maxOverdue,omitempty" validate:"omitempty,min=1" yaml:"maxOverdue,omitempty"`
	// MaxIDBytes is the longest id that is looked up. Default 512.
	MaxIDBytes *int `json:"maxIdBytes,omitempty" validate:"omitempty,min=1" yaml:"maxIdBytes,omitempty"`
	// Default is the cache and breaker settings of every segment.
	Default SegmentTuning `json:"default,omitzero" yaml:"default"`
}

// SegmentTuning is the breaker settings of the segments. An unset value takes the default.
type SegmentTuning struct {
	// BreakerCooldown is how long the breaker stays open. Default 10s.
	BreakerCooldown *Duration `json:"breakerCooldown,omitempty" validate:"-" yaml:"breakerCooldown,omitempty"`
	// BreakerFailures is the number of consecutive failed calls that open the breaker. Default 5.
	BreakerFailures *int `json:"breakerFailures,omitempty" validate:"omitempty,min=1" yaml:"breakerFailures,omitempty"`
	// NoBreaker turns the breaker off.
	NoBreaker *bool `json:"noBreaker,omitempty" validate:"-" yaml:"noBreaker,omitempty"`
	// Normalize is none (default) or trimLower, applied to the ids before the cache and the store.
	Normalize string `json:"normalize,omitempty" validate:"omitempty,oneof=none trimLower" yaml:"normalize,omitempty"`
}

func (s *Segments) applyDefaults() {
	s.WaitForStores = orDefault(s.WaitForStores, true)

	applyLRUDefaults(&s.LRU)

	r := &s.Resolver
	r.CallTimeout = orDefault(r.CallTimeout, Duration(DefaultSegmentCallTimeout))
	r.ShutdownGrace = orDefault(r.ShutdownGrace, Duration(DefaultSegmentShutdownGrace))
	r.MaxOverdue = orDefault(r.MaxOverdue, DefaultSegmentMaxOverdue)
	r.MaxIDBytes = orDefault(r.MaxIDBytes, DefaultSegmentMaxIDBytes)

	def := &r.Default
	if def.Normalize == "" {
		def.Normalize = NormalizeNone
	}

	def.BreakerCooldown = orDefault(def.BreakerCooldown, Duration(DefaultSegmentBreakerCooldown))
	def.BreakerFailures = orDefault(def.BreakerFailures, DefaultSegmentBreakerFailures)
	def.NoBreaker = orDefault(def.NoBreaker, false)
}

func applyLRUDefaults(lru *SegmentsLRU) {
	if lru.Off {
		return
	}

	lru.TTL = orDefault(lru.TTL, Duration(DefaultSegmentTTL))
	lru.NegativeTTL = orDefault(lru.NegativeTTL, Duration(DefaultSegmentNegativeTTL))
	lru.MaxEntries = orDefault(lru.MaxEntries, DefaultSegmentMaxEntries)
	lru.Shards = orDefault(lru.Shards, DefaultSegmentShards)
}

// EffectiveLRU is segments.lru with the defaults applied (the defaults alone when the file has no segments section).
// With Off set no other value is.
func (c *Config) EffectiveLRU() SegmentsLRU {
	var section Segments
	if c.Segments != nil {
		section = *c.Segments
	}

	section.applyDefaults()

	return section.LRU
}

// EffectiveResolver is the settings of the segment resolver that the relay runs with: the segments section of the file
// with the defaults applied, or the defaults alone when the file has no segments section. The relay and the segment
// tool of the CLI both read the normalization and the longest id from it, so that the tool stores what the relay looks
// up.
func (c *Config) EffectiveResolver() SegmentResolver {
	var section Segments
	if c.Segments != nil {
		section = *c.Segments
	}

	section.applyDefaults()

	return section.Resolver
}

// EffectiveWaitForStores reports whether /readyz waits for the first dial outcome of the segment stores in use:
// segments.waitForStores, true when unset.
func (c *Config) EffectiveWaitForStores() bool {
	return c.Segments == nil || c.Segments.WaitForStores == nil || *c.Segments.WaitForStores
}
