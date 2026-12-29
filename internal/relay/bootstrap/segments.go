package bootstrap

import (
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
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
	// LRU is the cache of the lookup segments: the settings every segment starts from (a segment overrides them in its
	// segments file). Settings only: a segment can turn its cache off with `enabled: false`, the bootstrap file cannot.
	LRU      flagspec.LRUSettings `json:"lru,omitzero"      validate:"-"    yaml:"lru"`
	Resolver SegmentResolver      `json:"resolver,omitzero" yaml:"resolver"`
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

// SegmentTuning is the breaker and normalization settings of the segments. An unset value takes the default.
type SegmentTuning struct {
	// Breaker is the circuit breaker of the lookup segments (a segment overrides the keys it writes in its segments
	// file). Default: on, 5 failures, 10s.
	Breaker flagspec.BreakerSettings `json:"breaker,omitzero" validate:"-" yaml:"breaker"`
	// Concurrency caps the lookup calls that run at once on one segment connection. Default: no cap.
	Concurrency SegmentConcurrency `json:"concurrency,omitzero" yaml:"concurrency"`
	// Normalize is none (default) or trimLower, applied to the ids before the cache and the store.
	Normalize string `json:"normalize,omitempty" validate:"omitempty,oneof=none trimLower" yaml:"normalize,omitempty"`
}

// SegmentConcurrency is the cap on the lookup calls of one segment connection.
type SegmentConcurrency struct {
	// Limit is the number of lookup calls that may run at once on one connection; a call over it does not wait and its
	// lookups follow the onError of their segment. 0, the default, is no cap.
	Limit *int `json:"limit,omitempty" validate:"omitempty,min=0" yaml:"limit,omitempty"`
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

	applyBreakerDefaults(&def.Breaker)

	def.Concurrency.Limit = orDefault(def.Concurrency.Limit, 0)
}

func applyBreakerDefaults(breaker *flagspec.BreakerSettings) {
	breaker.Enabled = orDefault(breaker.Enabled, true)
	breaker.Failures = orDefault(breaker.Failures, DefaultSegmentBreakerFailures)
	breaker.Cooldown = orDefault(breaker.Cooldown, flagspec.Duration(DefaultSegmentBreakerCooldown))
}

func applyLRUDefaults(lru *flagspec.LRUSettings) {
	lru.TTL = orDefault(lru.TTL, flagspec.Duration(DefaultSegmentTTL))
	lru.NegativeTTL = orDefault(lru.NegativeTTL, flagspec.Duration(DefaultSegmentNegativeTTL))
	lru.MaxEntries = orDefault(lru.MaxEntries, DefaultSegmentMaxEntries)
	lru.Shards = orDefault(lru.Shards, DefaultSegmentShards)
}

// EffectiveLRU is segments.lru with the defaults applied (the defaults alone when the file has no segments section).
func (c *Config) EffectiveLRU() flagspec.LRUSettings {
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
