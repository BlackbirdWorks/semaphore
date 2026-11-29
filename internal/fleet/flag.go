package fleet

import (
	"maps"
	"slices"
	"strconv"
	"time"
)

// Shape is the template a flag was generated from.
type Shape string

// The shapes of the generated flags.
const (
	// ShapeStatic serves one variation to everyone (boolean, string, number or object values).
	ShapeStatic Shape = "static"
	// ShapeRule has one targeting rule with a query; the default rule serves another variation.
	ShapeRule Shape = "rule"
	// ShapeRuleOrder has two rules that can both match: the first one wins.
	ShapeRuleOrder Shape = "rule-order"
	// ShapeAll is a percentage rollout at 100% of one variation: every key gets it.
	ShapeAll Shape = "percent-all"
	// ShapeSplit is a 50/50 percentage rollout: a key gets one of two variations.
	ShapeSplit Shape = "percent-split"
	// ShapeRuleSplit serves a 50/50 split to the contexts that match a rule and one variation to the others.
	ShapeRuleSplit Shape = "rule-split"
	// ShapeRampBefore is a progressive rollout that has not started: its initial variation.
	ShapeRampBefore Shape = "progressive-before"
	// ShapeRampInside is a progressive rollout inside its window, a quarter of the way from 0% to 100% of its end
	// variation: a key whose bucket is below 25% has the end variation.
	ShapeRampInside Shape = "progressive-inside"
	// ShapeRampAfter is a progressive rollout that has ended: its end variation.
	ShapeRampAfter Shape = "progressive-after"
	// ShapeStepApplied is a scheduled rollout with a step in the past (applied) and one in the future.
	ShapeStepApplied Shape = "scheduled-applied"
	// ShapeStepPending is a scheduled rollout whose only step is in the future.
	ShapeStepPending Shape = "scheduled-pending"
	// ShapeWindowIn is an experimentation whose window contains the instant: it evaluates normally.
	ShapeWindowIn Shape = "experiment-in"
	// ShapeWindowOut is an experimentation whose window is over: the flag is inactive.
	ShapeWindowOut Shape = "experiment-out"
)

func shapes() []Shape {
	return []Shape{
		ShapeStatic, ShapeRule, ShapeRuleOrder, ShapeAll, ShapeSplit, ShapeRuleSplit, ShapeRampBefore,
		ShapeRampInside, ShapeRampAfter, ShapeStepApplied, ShapeStepPending, ShapeWindowIn, ShapeWindowOut,
	}
}

// Window is the experimentation window of a flag.
type Window struct{ Start, End time.Time }

// Def is the definition of a flag in one generation.
type Def struct {
	Window     *Window
	Ramp       *Ramp
	Split      map[string]float64
	Default    string
	Shape      Shape
	Variations []Variation
	Rules      []Rule
	Steps      []Step
}

// Flag is a flag of a set with its definition in both generations.
type Flag struct {
	// Key is the key of the flag.
	Key     string
	defs    [2]Def
	changed bool
}

// Def returns the definition of the flag in generation gen (First or Reload).
func (f *Flag) Def(gen int) *Def { return &f.defs[gen-1] }

// Changes reports whether the reload changes the definition of the flag.
func (f *Flag) Changes() bool { return f.changed }

// Context is an evaluation context of a flag set.
type Context struct {
	// Key is the targeting key.
	Key string
	// Plan and Country are the attributes that the queries of the rules test.
	Plan, Country string
}

// Attrs returns the attributes of the context without the key.
func (c *Context) Attrs() map[string]any {
	return map[string]any{attrPlan: c.Plan, attrCountry: c.Country}
}

func (c *Context) attr(name string) string {
	if name == attrPlan {
		return c.Plan
	}

	return c.Country
}

func plans() []string     { return []string{"free", "pro", "enterprise"} }
func countries() []string { return []string{"FR", "DE", "US", "JP"} }

// newContexts builds the contexts of a set: every plan and every country appears, so a rule on a value of a context
// has contexts that match and contexts that do not.
func newContexts(r *rng, set string, n int) []Context {
	offset := r.intn(len(countries()))
	out := make([]Context, n)

	for i := range out {
		out[i] = Context{
			Key:     set + "-ctx-" + strconv.Itoa(i),
			Plan:    plans()[i%len(plans())],
			Country: countries()[(i+offset)%len(countries())],
		}
	}

	return out
}

func sameDef(a, b *Def) bool {
	sameRule := func(x, y Rule) bool { return x.Variation == y.Variation }
	sameStep := func(x, y Step) bool { return x.Default == y.Default }

	return a.Default == b.Default && slices.EqualFunc(a.Rules, b.Rules, sameRule) &&
		slices.EqualFunc(a.Steps, b.Steps, sameStep) && maps.Equal(a.Split, b.Split)
}
