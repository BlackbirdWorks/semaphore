package fleet

import (
	"hash/fnv"
	"maps"
	"slices"
	"time"
)

// The kinds of expectation.
const (
	// KindExact is one variation, with its value and reason.
	KindExact Kind = iota
	// KindInactive is a flag outside its experimentation window: the caller's default value is served.
	KindInactive
)

// The reasons of the engine, as a flag evaluation reports them (the OFREP endpoints collapse some of them, see
// [Expectation.OFREPReason]).
const (
	ReasonStatic              = "STATIC"
	ReasonDefault             = "DEFAULT"
	ReasonSplit               = "SPLIT"
	ReasonTargetingMatch      = "TARGETING_MATCH"
	ReasonTargetingMatchSplit = "TARGETING_MATCH_SPLIT"
	ReasonDisabled            = "DISABLED"
)

// The size of the hash space of a percentage: the sum of the weights, scaled.
const percentScale = 1000

// rampBuckets is the hash space of a progressive rollout: 100% scaled.
const rampBuckets = 100 * percentScale

// Kind says how a result is reported.
type Kind int

// Expectation is the result that an evaluation of a flag for a context must give.
type Expectation struct {
	// Value is the value of an exact result.
	Value any
	// Variant is the variation of an exact result.
	Variant string
	// Reason is the reason of the result: the rule that matched, a split, the default rule of a flag with rules, or a
	// static answer.
	Reason string
	// Kind says how the result is reported.
	Kind Kind
}

// OFREPReason is the reason that the OFREP endpoints report: they have no DEFAULT (TARGETING_MATCH) and no
// TARGETING_MATCH_SPLIT (SPLIT).
func (e *Expectation) OFREPReason() string {
	switch e.Reason {
	case ReasonDefault:
		return ReasonTargetingMatch
	case ReasonTargetingMatchSplit:
		return ReasonSplit
	default:
		return e.Reason
	}
}

// Expect returns the result of the flag for the context in generation gen. now is the instant of the run.
func (f *Flag) Expect(gen int, ctx *Context, now time.Time) Expectation {
	return f.Def(gen).expect(f.Key, ctx, now)
}

func (d *Def) value(name string) any {
	for i := range d.Variations {
		if d.Variations[i].Name == name {
			return d.Variations[i].Value
		}
	}

	return nil
}

func (d *Def) exact(name, reason string) Expectation {
	return Expectation{Kind: KindExact, Variant: name, Value: d.value(name), Reason: reason}
}

// Bucket is the bucket of a key in a percentage rollout: the FNV-1a (32 bit) hash of the flag key followed by the
// targeting key, modulo the sum of the weights times 1000. This is the documented bucketing of a rollout; the
// generator computes it here with the standard library so that the expectation of a split is exact and does not come
// from the engine.
func Bucket(flagKey, targetingKey string, mod uint32) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(flagKey + targetingKey))

	return h.Sum32() % mod
}

// pick is the variation that the weights give to the key: the buckets follow the names in reverse sorted order, each
// as wide as its weight times 1000.
func pick(weights map[string]float64, flagKey, targetingKey string) string {
	names := slices.Sorted(maps.Keys(weights))
	sum := 0.0

	for _, name := range names {
		sum += weights[name]
	}

	bucket := float64(Bucket(flagKey, targetingKey, uint32(sum*percentScale)))
	start := 0.0

	for _, name := range slices.Backward(names) {
		end := start + weights[name]*percentScale
		if start <= bucket && bucket < end {
			return name
		}

		start = end
	}

	return names[0]
}

func (d *Def) expect(flagKey string, ctx *Context, now time.Time) Expectation {
	if d.Window != nil && (now.Before(d.Window.Start) || now.After(d.Window.End)) {
		return Expectation{Kind: KindInactive, Reason: ReasonDisabled}
	}

	for i := range d.Rules {
		r := &d.Rules[i]
		if !r.matches(ctx) {
			continue
		}

		if r.Split != nil {
			return d.exact(pick(r.Split, flagKey, ctx.Key), ReasonTargetingMatchSplit)
		}

		return d.exact(r.Variation, ReasonTargetingMatch)
	}

	switch {
	case d.Ramp != nil:
		return d.ramp(flagKey, ctx, now)
	case d.Split != nil:
		return d.exact(pick(d.Split, flagKey, ctx.Key), d.splitReason())
	}

	def := d.Default

	for _, step := range d.Steps {
		if !step.At.After(now) {
			def = step.Default
		}
	}

	return d.exact(def, d.fallbackReason())
}

// fallbackReason is the reason of the default rule when it serves one variation: DEFAULT when the flag has rules.
func (d *Def) fallbackReason() string {
	if len(d.Rules) > 0 {
		return ReasonDefault
	}

	return ReasonStatic
}

// splitReason is the reason of a default rule with weights: a share of 100% for one variation is not dynamic.
func (d *Def) splitReason() string {
	for _, weight := range d.Split {
		if weight == fullShare {
			return d.fallbackReason()
		}
	}

	return ReasonSplit
}

// ramp is the result of a progressive rollout: the initial variation before the window, and inside it the end
// variation goes to the keys whose bucket is below the percentage at the instant, which grows linearly from the
// initial to the end percentage (after the window it holds the end percentage).
func (d *Def) ramp(flagKey string, ctx *Context, now time.Time) Expectation {
	ramp := d.Ramp
	if now.Before(ramp.InitialAt) {
		return d.exact(ramp.Initial, ReasonSplit)
	}

	current := ramp.EndPct * percentScale

	if now.Before(ramp.EndAt) {
		elapsed := now.Unix() - ramp.InitialAt.Unix()
		length := ramp.EndAt.Unix() - ramp.InitialAt.Unix()
		perSecond := (ramp.EndPct - ramp.InitialPct) * percentScale / float64(length)
		current = float64(elapsed)*perSecond + ramp.InitialPct*percentScale
	}

	if Bucket(flagKey, ctx.Key, rampBuckets) < uint32(current) {
		return d.exact(ramp.End, ReasonSplit)
	}

	return d.exact(ramp.Initial, ReasonSplit)
}
