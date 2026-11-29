package fleet

import (
	"maps"
	"slices"
	"strconv"
	"strings"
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
	// ShapeRampInside is a progressive rollout inside its window, ramping from 100% to 100% of its end variation.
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

// Variation is a named value of a flag.
type Variation struct {
	// Value is a JSON value as a decoded JSON document has it (float64 for every number).
	Value any
	// Name is the name of the variation, which OFREP reports as the variant.
	Name string
}

// Pred matches the contexts whose attribute has one of the values.
type Pred struct {
	Attr   string
	Values []string
}

// Rule is a targeting rule: all its predicates must match; it then serves a variation or a split.
type Rule struct {
	// Split, when not nil, is served in place of Variation: weights by variation name.
	Split     map[string]float64
	Name      string
	Variation string
	Preds     []Pred
}

// Ramp is a progressive rollout between two variations.
type Ramp struct {
	InitialAt, EndAt   time.Time
	Initial, End       string
	InitialPct, EndPct float64
}

// Step is a scheduled change of the default rule.
type Step struct {
	At      time.Time
	Default string
}

// Window is the experimentation window of a flag.
type Window struct{ Start, End time.Time }

// Def is the definition of a flag in one generation.
type Def struct {
	Window     *Window
	Ramp       *Ramp
	Split      map[string]float64
	Default    string
	Variations []Variation
	Rules      []Rule
	Steps      []Step
	Shape      Shape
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
func (c *Context) Attrs() map[string]any { return map[string]any{"plan": c.Plan, "country": c.Country} }

func (c *Context) attr(name string) string {
	if name == "plan" {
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
			Country: countries()[(i/len(plans())+i+offset)%len(countries())],
		}
	}

	return out
}

func (p *Pred) matches(c *Context) bool { return slices.Contains(p.Values, c.attr(p.Attr)) }

func (r *Rule) matches(c *Context) bool {
	for i := range r.Preds {
		if !r.Preds[i].matches(c) {
			return false
		}
	}

	return true
}

// Query is the query of the rule in the query language of the relay: its predicates joined with and.
func (r *Rule) Query() string {
	parts := make([]string, len(r.Preds))

	for i, p := range r.Preds {
		quoted := make([]string, len(p.Values))
		for j, v := range p.Values {
			quoted[j] = strconv.Quote(v)
		}

		if len(quoted) == 1 {
			parts[i] = p.Attr + " eq " + quoted[0]
		} else {
			parts[i] = p.Attr + " in [" + strings.Join(quoted, ", ") + "]"
		}
	}

	return strings.Join(parts, " and ")
}

// newFlag builds flag number index of a set.
func newFlag(r *rng, now time.Time, index int, ctxs []Context) *Flag {
	shape := shapes()[index%len(shapes())]
	flag := &Flag{Key: "f" + pad(index) + "-" + string(shape)}
	first := buildDef(r, shape, now, ctxs)
	flag.defs[0] = first
	flag.defs[1] = first

	// the reload changes every third flag, when its shape shows a change
	if index%3 == 0 {
		flag.defs[1] = first.reloaded()
		flag.changed = flag.defs[1].Shape != first.Shape || !sameDef(&first, &flag.defs[1])
	}

	return flag
}

func variationsOf(r *rng, index int) []Variation {
	switch r.intn(4) {
	case 0:
		return []Variation{{Name: "on", Value: true}, {Name: "off", Value: false}}
	case 1:
		return []Variation{{Name: "a", Value: "alpha-" + strconv.Itoa(index)}, {Name: "b", Value: "beta"}, {Name: "c", Value: "gamma"}}
	case 2:
		return []Variation{{Name: "a", Value: float64(index)}, {Name: "b", Value: 2.5}, {Name: "c", Value: float64(-7)}}
	default:
		return []Variation{
			{Name: "a", Value: map[string]any{"color": "blue", "size": float64(index), "tags": []any{"x", "y"}}},
			{Name: "b", Value: map[string]any{"color": "red", "size": float64(1), "tags": []any{}}},
			{Name: "c", Value: map[string]any{"color": "green", "nested": map[string]any{"on": true}}},
		}
	}
}

// buildDef builds the first definition of a shape. A rule is built on the values of a context of the set, so that
// at least one context matches it.
func buildDef(r *rng, shape Shape, now time.Time, ctxs []Context) Def {
	vars := variationsOf(r, r.intn(1000))
	names := make([]string, len(vars))

	for i := range vars {
		names[i] = vars[i].Name
	}

	pick := func(n int) string { return names[(n)%len(names)] }
	d := Def{Shape: shape, Variations: vars, Default: pick(r.intn(len(names)))}
	other := func(not string) string {
		i := slices.Index(names, not)

		return names[(i+1)%len(names)]
	}
	rule := func(name string, c *Context, attr string) Rule {
		return Rule{Name: name, Preds: []Pred{{Attr: attr, Values: []string{c.attr(attr)}}}}
	}
	hour := time.Hour

	switch shape {
	case ShapeRule, ShapeRuleSplit:
		c := &ctxs[r.intn(len(ctxs))]
		rl := rule("r1", c, "plan")
		rl.Variation = other(d.Default)

		if shape == ShapeRuleSplit {
			rl.Variation = ""
			rl.Split = map[string]float64{names[0]: 50, names[1]: 50}
		}

		d.Rules = []Rule{rl}
	case ShapeRuleOrder:
		c1, c2 := &ctxs[r.intn(len(ctxs))], &ctxs[r.intn(len(ctxs))]
		first := rule("r1", c1, "plan")
		first.Variation = other(d.Default)
		second := rule("r2", c2, "country")
		second.Variation = other(first.Variation)
		d.Rules = []Rule{first, second}
	case ShapeAll:
		d.Split = map[string]float64{d.Default: 100, other(d.Default): 0}
	case ShapeSplit:
		d.Split = map[string]float64{names[0]: 50, names[1]: 50}
	case ShapeRampBefore:
		d.Ramp = &Ramp{Initial: d.Default, End: other(d.Default), InitialAt: now.Add(hour), EndAt: now.Add(2 * hour), InitialPct: 0, EndPct: 100}
	case ShapeRampInside:
		d.Ramp = &Ramp{Initial: d.Default, End: other(d.Default), InitialAt: now.Add(-hour), EndAt: now.Add(hour), InitialPct: 100, EndPct: 100}
	case ShapeRampAfter:
		d.Ramp = &Ramp{Initial: d.Default, End: other(d.Default), InitialAt: now.Add(-2 * hour), EndAt: now.Add(-hour), InitialPct: 0, EndPct: 100}
	case ShapeStepApplied:
		next := other(d.Default)
		d.Steps = []Step{{At: now.Add(-hour), Default: next}, {At: now.Add(hour), Default: other(next)}}
	case ShapeStepPending:
		d.Steps = []Step{{At: now.Add(hour), Default: other(d.Default)}}
	case ShapeWindowIn:
		d.Window = &Window{Start: now.Add(-hour), End: now.Add(hour)}
	case ShapeWindowOut:
		d.Window = &Window{Start: now.Add(-3 * hour), End: now.Add(-2 * hour)}
	case ShapeStatic:
	}

	return d
}

// reloaded is the definition of the second generation: for the shapes whose result a change shows, a rotated
// variation (or flipped weights); the others stay as they are.
func (d *Def) reloaded() Def {
	out := *d
	next := func(name string) string {
		for i := range d.Variations {
			if d.Variations[i].Name == name {
				return d.Variations[(i+1)%len(d.Variations)].Name
			}
		}

		return name
	}

	switch d.Shape {
	case ShapeStatic:
		out.Default = next(d.Default)
	case ShapeRule, ShapeRuleOrder:
		out.Rules = slices.Clone(d.Rules)
		out.Rules[0].Variation = next(d.Rules[0].Variation)
	case ShapeAll:
		out.Split = map[string]float64{}
		for name, weight := range d.Split {
			out.Split[name] = 100 - weight
		}
	case ShapeStepApplied:
		out.Steps = slices.Clone(d.Steps)
		out.Steps[0].Default = next(d.Steps[0].Default)
	default:
	}

	return out
}

func sameDef(a, b *Def) bool {
	return a.Default == b.Default && slices.EqualFunc(a.Rules, b.Rules, func(x, y Rule) bool { return x.Variation == y.Variation }) &&
		slices.EqualFunc(a.Steps, b.Steps, func(x, y Step) bool { return x.Default == y.Default }) && maps.Equal(a.Split, b.Split)
}
