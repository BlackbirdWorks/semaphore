package flagspec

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
	TTL *Duration `json:"ttl,omitempty" yaml:"ttl,omitempty"`
	// NegativeTTL is how long a non-member is cached, a duration such as "5s".
	NegativeTTL *Duration `json:"negativeTtl,omitempty" yaml:"negativeTtl,omitempty"`
}

// SegmentLRU is the cache of one lookup segment: the settings of [LRUSettings], and Enabled, which is only for a
// segment. `enabled: false` means the segment is never cached. The other keys are then not used, but they are still
// checked: an invalid value or an unknown key beside `enabled: false` is an error, as it is without it.
type SegmentLRU struct {
	LRUSettings `yaml:",inline"`

	// Enabled turns the cache of the segment on or off. Default true.
	Enabled *bool `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	// Hold turns on holding the whole set in memory for a segment of the set layout whose members fit in maxEntries:
	// every lookup is then answered from memory, and the set is read again every ttl (or negativeTtl, when shorter).
	// Default true. `hold: false` keeps one lookup per id in the cache. The keys layout is never held.
	Hold *bool `json:"hold,omitempty" yaml:"hold,omitempty"`
}

// Disabled reports whether the segment is never cached (`enabled: false`).
func (l *SegmentLRU) Disabled() bool { return l != nil && l.Enabled != nil && !*l.Enabled }

// HoldOff reports whether the segment never holds its set whole (`hold: false`).
func (l *SegmentLRU) HoldOff() bool { return l != nil && l.Hold != nil && !*l.Hold }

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

// Problems checks the settings that decoding cannot refuse (a value built in Go): a duration is above zero, maxEntries
// and shards are 1 or more. There is no upper bound: the operator chooses the size. A key that is not written is not
// checked.
func (l *LRUSettings) Problems() []LRUProblem {
	var problems []LRUProblem

	for _, field := range []struct {
		value *Duration
		key   string
	}{{l.TTL, LRUKeyTTL}, {l.NegativeTTL, LRUKeyNegativeTTL}} {
		if field.value != nil && *field.value <= 0 {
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
