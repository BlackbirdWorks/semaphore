package fleet

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// The names of the attributes of a context.
const (
	attrPlan    = "plan"
	attrCountry = "country"
)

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

// Query is the query of the rule in the query language of the relay: its predicates joined with and.
func (r *Rule) Query() string {
	parts := make([]string, len(r.Preds))

	for i, pred := range r.Preds {
		quoted := make([]string, len(pred.Values))
		for j, v := range pred.Values {
			quoted[j] = strconv.Quote(v)
		}

		if len(quoted) == 1 {
			parts[i] = pred.Attr + " eq " + quoted[0]
		} else {
			parts[i] = pred.Attr + " in [" + strings.Join(quoted, ", ") + "]"
		}
	}

	return strings.Join(parts, " and ")
}

func (p *Pred) matches(ctx *Context) bool { return slices.Contains(p.Values, ctx.attr(p.Attr)) }

func (r *Rule) matches(ctx *Context) bool {
	for i := range r.Preds {
		if !r.Preds[i].matches(ctx) {
			return false
		}
	}

	return true
}
