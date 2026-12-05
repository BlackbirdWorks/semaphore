package flagspec

import "time"

// LRUSettings are the settings of the cache of lookup segments: the bootstrap file gives them once for every segment
// (segments.lru) and a segment overrides the keys it writes. A key that is left out is inherited: from the bootstrap
// file, then from the built-in default (30s, 5s, 10000, 16). The same rules hold at both places, see
// [LRUSettings.Problems].
type LRUSettings struct {
	// MaxEntries bounds the cached answers of the segment, 1 or more.
	MaxEntries *int `json:"maxEntries,omitempty" jsonschema:"minimum=1" yaml:"maxEntries,omitempty"`
	// Shards is the number of locks of the cache, 1 or more; more shards than entries have no effect.
	Shards *int `json:"shards,omitempty" jsonschema:"minimum=1" yaml:"shards,omitempty"`
	// TTL is how long a member is cached, a duration such as "30s".
	TTL *string `json:"ttl,omitempty" yaml:"ttl,omitempty"`
	// NegativeTTL is how long a non-member is cached, a duration such as "5s".
	NegativeTTL *string `json:"negativeTtl,omitempty" yaml:"negativeTtl,omitempty"`
}

// SegmentLRU is the cache of one lookup segment: the settings of [LRUSettings], and Enabled, which is only for a
// segment. `enabled: false` means the segment is never cached (the other keys are then ignored).
type SegmentLRU struct {
	LRUSettings `yaml:",inline"`

	// Enabled turns the cache of the segment on or off. Default true.
	Enabled *bool `json:"enabled,omitempty" yaml:"enabled,omitempty"`
}

// Disabled reports whether the segment is never cached (`enabled: false`).
func (l *SegmentLRU) Disabled() bool { return l != nil && l.Enabled != nil && !*l.Enabled }

// The keys of [LRUSettings] that a [LRUProblem] names.
const (
	LRUKeyTTL         = "ttl"
	LRUKeyNegativeTTL = "negativeTtl"
	LRUKeyMaxEntries  = "maxEntries"
	LRUKeyShards      = "shards"
)

// LRUProblem is one setting of an [LRUSettings] that is not allowed.
type LRUProblem struct {
	// Key is the key of the setting, one of the LRUKey constants.
	Key string
	// Reason says what is wrong.
	Reason string
}

// Problems checks the settings: a duration is written as "30s" and is above zero, maxEntries and shards are 1 or
// more. There is no upper bound: the operator chooses the size. A key that is not written is not checked.
func (l *LRUSettings) Problems() []LRUProblem {
	var problems []LRUProblem

	for _, field := range []struct {
		text *string
		key  string
	}{{l.TTL, LRUKeyTTL}, {l.NegativeTTL, LRUKeyNegativeTTL}} {
		if field.text == nil {
			continue
		}

		value, err := time.ParseDuration(*field.text)

		switch {
		case err != nil:
			problems = append(problems, LRUProblem{Key: field.key, Reason: "is not a duration such as 30s"})
		case value <= 0:
			problems = append(problems, LRUProblem{Key: field.key, Reason: "must be above 0"})
		}
	}

	for _, field := range []struct {
		value *int
		key   string
	}{{l.MaxEntries, LRUKeyMaxEntries}, {l.Shards, LRUKeyShards}} {
		if field.value != nil && *field.value < 1 {
			problems = append(problems, LRUProblem{Key: field.key, Reason: "must be at least 1"})
		}
	}

	return problems
}
