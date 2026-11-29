// Package fleet generates a seeded deployment of many flag sets for the fleet end-to-end test (issue #84): the
// bootstrap file, the documents to publish (flag sets and flags) and the manifest, a list of evaluation contexts per
// flag set, and the result that each evaluation must give.
//
// The expected results are derived by construction, never by running the engine: every flag comes from a small
// template whose outcome for a context follows from how the context was built (a rule that names a plan expects its
// variation for a context of that plan), and the time shapes (progressive, scheduled, experimentation) are placed
// before, inside or after their window relative to the instant that the caller gives. A percentage split cannot be
// predicted for one key without the hash: the generator computes the documented bucketing ([Bucket], FNV-1a from the
// standard library) itself, so a split is as exact as any other expectation.
//
// The same seed, size and instant give the same bytes. A [Fleet] holds two generations: the first, and a reload in
// which a known subset of the flags changed.
package fleet

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// The two generations of a fleet.
const (
	// First is the generation that the relay starts on.
	First = 1
	// Reload is the generation that is published in the middle of a run.
	Reload = 2
)

// ErrUnknownSize is returned for a size name that is neither small nor full.
var ErrUnknownSize = errors.New("unknown fleet size")

// ErrInvalidConfig is returned when the configuration cannot produce a fleet.
var ErrInvalidConfig = errors.New("invalid fleet configuration")

// Size is how big a fleet is.
type Size struct {
	// Name is "small" or "full".
	Name string
	// FlagSets is the number of flag sets.
	FlagSets int
	// FlagsPerSet is the number of flags of each flag set.
	FlagsPerSet int
	// Contexts is the number of evaluation contexts of each flag set.
	Contexts int
}

// SizeSmall is the size of the pull request run.
func SizeSmall() Size {
	return Size{Name: NameSmall, FlagSets: smallSets, FlagsPerSet: smallFlags, Contexts: contextsPerSet}
}

// SizeFull is the size of the scheduled run: hundreds of flag sets, tens of thousands of flags.
func SizeFull() Size {
	return Size{Name: NameFull, FlagSets: fullSets, FlagsPerSet: fullFlags, Contexts: contextsPerSet}
}

// The names of the sizes.
const (
	NameSmall = "small"
	NameFull  = "full"
)

// The dimensions of the two sizes.
const (
	smallSets      = 6
	smallFlags     = 26
	fullSets       = 300
	fullFlags      = 100
	contextsPerSet = 8
)

// SizeNamed returns the size with the given name.
func SizeNamed(name string) (Size, error) {
	switch name {
	case NameSmall:
		return SizeSmall(), nil
	case NameFull:
		return SizeFull(), nil
	default:
		return Size{}, fmt.Errorf("%w: %q (want small or full)", ErrUnknownSize, name)
	}
}

// Config is the input of [New].
type Config struct {
	// Now is the instant the time shapes are placed around: the value of clock.Now during the run.
	Now time.Time
	// Size is the number of flag sets, flags and contexts.
	Size Size
	// Seed selects the fleet: the same seed gives the same bytes.
	Seed uint64
	// TrackEvents makes every flag collect its evaluation events (the exporters get one event per evaluation).
	TrackEvents bool
}

// Fleet is a generated deployment with its two generations.
type Fleet struct {
	// Sets are the flag sets, in name order.
	Sets  []*Set
	now   time.Time
	size  Size
	track bool
}

// Set is one flag set: its key, its flags and the contexts it is evaluated with.
type Set struct {
	// Name is the name of the flag set (its flags object is "flags-" and the name).
	Name string
	// APIKey is the plain key of the flag set. The first set has a key shaped like a UUID.
	APIKey string
	// Flags are the flags of the set, in key order.
	Flags []*Flag
	// Contexts are the evaluation contexts of the set.
	Contexts []Context
	track    bool
}

// maxSets bounds the number of flag sets (the names have four digits).
const maxSets = 9999

// New generates the fleet of cfg.
func New(cfg *Config) (*Fleet, error) {
	size := cfg.Size
	if size.FlagSets < 1 || size.FlagsPerSet < 1 || size.Contexts < 1 || size.FlagSets > maxSets {
		return nil, fmt.Errorf("%w: %+v", ErrInvalidConfig, size)
	}

	out := &Fleet{now: cfg.Now.UTC(), size: size, Sets: make([]*Set, size.FlagSets), track: cfg.TrackEvents}

	for i := range out.Sets {
		out.Sets[i] = newSet(out.now, cfg.Seed, i, &size)
		out.Sets[i].track = cfg.TrackEvents
	}

	return out, nil
}

// Size returns the size of the fleet.
func (f *Fleet) Size() Size { return f.size }

// Now returns the instant the time shapes are placed around.
func (f *Fleet) Now() time.Time { return f.now }

// Flags returns the number of flags of the fleet.
func (f *Fleet) Flags() int { return f.size.FlagSets * f.size.FlagsPerSet }

// Changed returns the keys of the flags of the set whose definition differs between the two generations.
func (s *Set) Changed() []string {
	var keys []string

	for _, flag := range s.Flags {
		if flag.Changes() {
			keys = append(keys, flag.Key)
		}
	}

	return keys
}

func newSet(now time.Time, seed uint64, index int, size *Size) *Set {
	r := newRNG(seed, pad(index))
	set := &Set{Name: "set-" + pad(index), APIKey: apiKey(r, index)}
	set.Contexts = newContexts(r, set.Name, size.Contexts)
	set.Flags = make([]*Flag, size.FlagsPerSet)

	for i := range set.Flags {
		set.Flags[i] = newFlag(r, now, set.Name, i, set.Contexts)
	}

	return set
}

func pad(n int) string {
	s := strconv.Itoa(n)
	for len(s) < 4 {
		s = "0" + s
	}

	return s
}

// The lengths of the parts of a key.
const (
	uuidA    = 8
	uuidB    = 4
	uuidC    = 3
	uuidD    = 12
	tokenLen = 16
)

// apiKey is a plain string key. The first set uses the shape of a UUID, the others a prefixed token; none is the
// hashed entry form.
func apiKey(r *rng, index int) string {
	hexa := func(n int) string {
		const digits = "0123456789abcdef"

		out := make([]byte, n)
		for i := range out {
			out[i] = digits[r.intn(len(digits))]
		}

		return string(out)
	}

	if index == 0 {
		return hexa(uuidA) + "-" + hexa(uuidB) + "-4" + hexa(uuidC) + "-a" + hexa(uuidC) + "-" + hexa(uuidD)
	}

	return "fleet-key-" + pad(index) + "-" + hexa(tokenLen)
}
