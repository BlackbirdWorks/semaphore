package fleet

import (
	"slices"
	"strconv"
	"time"
)

// The weights of the splits, in percent.
const (
	fullShare = 100
	halfShare = 50
)

// The kinds of values that a flag has.
const (
	kindBool = iota
	kindString
	kindNumber
	kindObject
	kindCount
)

// reloadEvery is the stride of the flags that the reload changes (when their shape shows a change).
const reloadEvery = 3

// valueRange bounds the numbers that the values of the variations carry.
const valueRange = 1000

const (
	hour          = time.Hour
	twoHourWindow = 2 * time.Hour
	// rampWindow is the length of the progressive window inside which the instant is; rampLead is how far into it.
	rampWindow = 10000 * time.Second
	rampLead   = 2500 * time.Second
	colorKey   = "color"
	pickedNum  = 2.5
)

// newFlag builds flag number index of a set.
func newFlag(r *rng, now time.Time, set string, index int, ctxs []Context) *Flag {
	shape := shapes()[index%len(shapes())]
	flag := &Flag{Key: set + "-f" + pad(index) + "-" + string(shape)}
	first := buildDef(r, shape, now, ctxs)
	flag.defs[0] = first
	flag.defs[1] = first

	if index%reloadEvery == 0 {
		flag.defs[1] = first.reloaded()
		flag.changed = !sameDef(&first, &flag.defs[1])
	}

	return flag
}

func variationsOf(r *rng) []Variation {
	index := r.intn(valueRange)

	switch r.intn(kindCount) {
	case kindBool:
		return []Variation{{Name: "on", Value: true}, {Name: "off", Value: false}}
	case kindString:
		return []Variation{
			{Name: "a", Value: "alpha-" + strconv.Itoa(index)}, {Name: "b", Value: "beta"}, {Name: "c", Value: "gamma"},
		}
	case kindNumber:
		return []Variation{
			{Name: "a", Value: float64(index)},
			{Name: "b", Value: pickedNum},
			{Name: "c", Value: float64(-7)},
		}
	default:
		return []Variation{
			{Name: "a", Value: map[string]any{colorKey: "blue", "size": float64(index), "tags": []any{"x", "y"}}},
			{Name: "b", Value: map[string]any{colorKey: "red", "size": float64(1), "tags": []any{}}},
			{Name: "c", Value: map[string]any{colorKey: "green", "nested": map[string]any{"on": true}}},
		}
	}
}

// builder holds what the templates of the shapes share.
type builder struct {
	now   time.Time
	r     *rng
	ctxs  []Context
	names []string
}

// other is a variation that is not name.
func (b *builder) other(name string) string {
	return b.names[(slices.Index(b.names, name)+1)%len(b.names)]
}

// rule is a rule on an attribute of a context of the set, so that at least one context matches it.
func (b *builder) rule(name, attr string) Rule {
	ctx := &b.ctxs[b.r.intn(len(b.ctxs))]

	return Rule{Name: name, Preds: []Pred{{Attr: attr, Values: []string{ctx.attr(attr)}}}}
}

// buildDef builds the first definition of a shape.
func buildDef(r *rng, shape Shape, now time.Time, ctxs []Context) Def {
	vars := variationsOf(r)
	b := &builder{r: r, ctxs: ctxs, now: now, names: make([]string, len(vars))}

	for i := range vars {
		b.names[i] = vars[i].Name
	}

	def := Def{Shape: shape, Variations: vars, Default: b.names[r.intn(len(b.names))]}

	switch shape {
	case ShapeRule, ShapeRuleSplit, ShapeRuleOrder:
		b.rules(&def)
	case ShapeAll:
		def.Split = map[string]float64{def.Default: fullShare, b.other(def.Default): 0}
	case ShapeSplit:
		def.Split = map[string]float64{b.names[0]: halfShare, b.names[1]: halfShare}
	case ShapeRampBefore, ShapeRampInside, ShapeRampAfter:
		b.ramp(&def)
	case ShapeStepApplied, ShapeStepPending:
		b.steps(&def)
	case ShapeWindowIn:
		def.Window = &Window{Start: now.Add(-hour), End: now.Add(hour)}
	case ShapeWindowOut:
		def.Window = &Window{Start: now.Add(-3 * hour), End: now.Add(-2 * hour)}
	case ShapeStatic:
	}

	return def
}

func (b *builder) rules(def *Def) {
	first := b.rule("r1", attrPlan)
	first.Variation = b.other(def.Default)

	def.Rules = []Rule{first}

	if def.Shape == ShapeRuleSplit {
		def.Rules[0].Variation = ""
		def.Rules[0].Split = map[string]float64{b.names[0]: halfShare, b.names[1]: halfShare}
	}

	if def.Shape == ShapeRuleOrder {
		second := b.rule("r2", attrCountry)
		second.Variation = b.other(first.Variation)
		def.Rules = append(def.Rules, second)
	}
}

// ramp places a progressive rollout before its window, inside it or after it.
func (b *builder) ramp(def *Def) {
	ramp := &Ramp{Initial: def.Default, End: b.other(def.Default), InitialPct: 0, EndPct: fullShare}

	ramp.InitialAt, ramp.EndAt = b.now.Add(-twoHourWindow), b.now.Add(-hour)

	if def.Shape == ShapeRampBefore {
		ramp.InitialAt, ramp.EndAt = b.now.Add(hour), b.now.Add(twoHourWindow)
	}

	if def.Shape == ShapeRampInside {
		// a quarter of the way: the end variation goes to the keys whose bucket is in the first 25% (the window is
		// 10,000 seconds, so the percentage at the instant is exact: 25,000 of 100,000)
		ramp.InitialAt, ramp.EndAt = b.now.Add(-rampLead), b.now.Add(rampWindow-rampLead)
	}

	def.Ramp = ramp
}

// steps places the scheduled changes of the default rule: one in the past and one in the future, or one in the future.
func (b *builder) steps(def *Def) {
	if def.Shape == ShapeStepPending {
		def.Steps = []Step{{At: b.now.Add(hour), Default: b.other(def.Default)}}

		return
	}

	next := b.other(def.Default)
	def.Steps = []Step{{At: b.now.Add(-hour), Default: next}, {At: b.now.Add(hour), Default: b.other(next)}}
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
			out.Split[name] = fullShare - weight
		}
	case ShapeStepApplied:
		out.Steps = slices.Clone(d.Steps)
		out.Steps[0].Default = next(d.Steps[0].Default)
	case ShapeSplit, ShapeRuleSplit, ShapeRampBefore, ShapeRampInside, ShapeRampAfter, ShapeStepPending, ShapeWindowIn,
		ShapeWindowOut:
	}

	return out
}
