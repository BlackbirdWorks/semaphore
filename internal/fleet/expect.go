package fleet

import (
	"math"
	"time"
)

// Kind says how a result is predicted.
type Kind int

// The kinds of expectation.
const (
	// KindExact is one variation, with its value.
	KindExact Kind = iota
	// KindSplit is one of the variations of a split, each with a weight: which one a key gets is the hash of the
	// engine, so only the distribution over many keys is checked (see [Tally]).
	KindSplit
	// KindInactive is a flag outside its experimentation window: the caller's default value is served.
	KindInactive
)

// Expectation is the result that an evaluation of a flag for a context must give.
type Expectation struct {
	// Value is the value of an exact result.
	Value any
	// Values are the values of the variations that the result may have, by name.
	Values map[string]any
	// Weights are the weights of the variations of a split (KindSplit), by name.
	Weights map[string]float64
	// Variant is the variation of an exact result.
	Variant string
	// Kind says how the result is predicted.
	Kind Kind
}

// Expect returns the result of the flag for the context in generation gen. now is the instant of the run.
func (f *Flag) Expect(gen int, ctx *Context, now time.Time) Expectation {
	return f.Def(gen).expect(ctx, now)
}

func (d *Def) value(name string) any {
	for i := range d.Variations {
		if d.Variations[i].Name == name {
			return d.Variations[i].Value
		}
	}

	return nil
}

func (d *Def) exact(name string) Expectation {
	return Expectation{Kind: KindExact, Variant: name, Value: d.value(name)}
}

func (d *Def) split(weights map[string]float64) Expectation {
	// a share of 100% gives that variation to every key: the engine does not hash then, and the result is exact
	total := 0.0
	for _, weight := range weights {
		total += weight
	}

	for name, weight := range weights {
		if weight == total {
			return d.exact(name)
		}
	}

	values := make(map[string]any, len(weights))
	for name := range weights {
		values[name] = d.value(name)
	}

	return Expectation{Kind: KindSplit, Weights: weights, Values: values}
}

func (d *Def) expect(ctx *Context, now time.Time) Expectation {
	if d.Window != nil && (now.Before(d.Window.Start) || now.After(d.Window.End)) {
		return Expectation{Kind: KindInactive}
	}

	for i := range d.Rules {
		r := &d.Rules[i]
		if !r.matches(ctx) {
			continue
		}

		if r.Split != nil {
			return d.split(r.Split)
		}

		return d.exact(r.Variation)
	}

	switch {
	case d.Ramp != nil:
		if now.Before(d.Ramp.InitialAt) {
			return d.exact(d.Ramp.Initial)
		}

		// inside the window the ramp goes from InitialPct to EndPct of the end variation: both are 100 here, and
		// after the window it holds EndPct, which is 100 too
		return d.exact(d.Ramp.End)
	case d.Split != nil:
		return d.split(d.Split)
	}

	def := d.Default

	for _, step := range d.Steps {
		if !step.At.After(now) {
			def = step.Default
		}
	}

	return d.exact(def)
}

// Tally checks the distribution of the results of the splits. A split cannot be predicted for one key: for every
// result of a split it adds the chance that the first variation (by name) is served, and Check compares the number of
// times it was served with the sum of the chances, within [Tolerance] standard deviations.
type Tally struct {
	// Samples is the number of results added.
	Samples int
	// Hits is how many of them served the first variation of their split.
	Hits int
	mean float64
	vari float64
}

// Tolerance is the number of standard deviations (of a sum of independent draws) that the observed count may be
// away from the expected one. At six, a correct engine fails a check with a probability of about 2e-9.
const Tolerance = 6

// Add records a result for a split expectation: variant is the variation that was served.
func (t *Tally) Add(want *Expectation, variant string) {
	if want.Kind != KindSplit {
		return
	}

	first, total := "", 0.0

	for name, weight := range want.Weights {
		total += weight

		if first == "" || name < first {
			first = name
		}
	}

	p := want.Weights[first] / total
	t.Samples++
	t.mean += p
	t.vari += p * (1 - p)

	if variant == first {
		t.Hits++
	}
}

// Merge adds the counts of other.
func (t *Tally) Merge(other *Tally) {
	t.Samples += other.Samples
	t.Hits += other.Hits
	t.mean += other.mean
	t.vari += other.vari
}

// Expected returns the expected number of hits and the allowed distance from it.
func (t *Tally) Expected() (float64, float64) {
	return t.mean, Tolerance * math.Sqrt(t.vari)
}

// Check reports whether the observed count is within the tolerance of the expected one.
func (t *Tally) Check() bool {
	mean, bound := t.Expected()

	return math.Abs(float64(t.Hits)-mean) <= bound
}

// Matches reports whether a served variant and value are a result that the expectation allows. An inactive flag
// matches no variant: the caller checks the way the relay reports it.
func (e *Expectation) Matches(variant string, value any, equal func(want, got any) bool) bool {
	switch e.Kind {
	case KindExact:
		return variant == e.Variant && equal(e.Value, value)
	case KindSplit:
		want, ok := e.Values[variant]

		return ok && equal(want, value)
	case KindInactive:
		return false
	}

	return false
}
