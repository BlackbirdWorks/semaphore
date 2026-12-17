package flagdef

import (
	"slices"
)

// percentagePlan is what the percentage rollout of a rule computes from its percentages alone: the sorted names, the
// modulus of the hash and the bounds of every bucket. It is derived data, built by the validation of the flag (or by
// the build of a scheduled flag) before the flag is published, and only read afterwards: a plan is never written
// lazily on a rule that evaluations share.
//
// source is the percentages that the plan was built from. A plan is used only while the rule still has these very
// percentages ([Rule.percentagePlan]): a rule whose percentages were replaced (a scheduled step, a merge, a copy that
// edits them) falls back to the computation from the percentages.
type percentagePlan struct {
	// last is the last variation that has a share: it takes a hash that is beyond the end of the last bucket.
	last    string
	source  *map[string]float64
	buckets []percentageBucket
	// modulus is the legacy hash modulus: the sum of the percentages, scaled and truncated.
	modulus uint32
}

// percentageBucket is the range [low, high) of the hashes that select a variation.
type percentageBucket struct {
	name      string
	low, high uint32
}

// newPercentagePlan builds the plan of the percentages of the rule (none is the empty set). The buckets are in the
// order the computation from the percentages walks them: the names sorted, last to first.
func (r *Rule) newPercentagePlan() *percentagePlan {
	var percentage map[string]float64
	if r.Percentages != nil {
		percentage = *r.Percentages
	}

	names := make([]string, 0, len(percentage))
	for name := range percentage {
		names = append(names, name)
	}

	slices.Sort(names)

	sum := float64(0)
	for _, name := range slices.Backward(names) {
		sum += percentage[name]
	}

	plan := &percentagePlan{
		source:  r.Percentages,
		buckets: make([]percentageBucket, 0, len(names)),
		modulus: uint32(sum * PercentageMultiplier),
	}

	start := float64(0)

	for _, name := range slices.Backward(names) {
		pct := percentage[name]
		end := start + (pct * PercentageMultiplier)

		plan.buckets = append(plan.buckets, percentageBucket{name: name, low: uint32(start), high: uint32(end)})

		if pct > 0 {
			plan.last = name
		}

		start = end
	}

	return plan
}

// variation is the variation of the hash. It answers what variationFromBuckets answers for the same percentages.
func (p *percentagePlan) variation(hash uint32) (string, error) {
	for i := range p.buckets {
		if p.buckets[i].low <= hash && p.buckets[i].high > hash {
			return p.buckets[i].name, nil
		}
	}

	if p.last != "" {
		// the hash is beyond the end of the last bucket: rounding of the modulus, the last bucket takes it.
		return p.last, nil
	}

	return "", errImpossibleToFindThe
}

// percentagePlan returns the plan of the rule, or nil when the rule has none or its percentages are not the ones the
// plan was built from.
func (r *Rule) percentagePlan() *percentagePlan {
	if plan := r.plan; plan != nil && plan.source == r.Percentages {
		return plan
	}

	return nil
}

// buildPercentagePlan builds the plan of the rule when it has percentages and none that is current. A rule that
// holds the plan of its percentages is left alone, without any write: a flag that was published is validated again
// (the rules of a loaded flag can be shared with the next load) while readers copy and evaluate it. Call it only
// from the validation of a flag and from the build of a scheduled flag, never lazily on an evaluation.
func (r *Rule) buildPercentagePlan() {
	if r.Percentages == nil || len(*r.Percentages) == 0 {
		if r.plan != nil {
			r.plan = nil
		}

		return
	}

	if r.percentagePlan() == nil {
		r.plan = r.newPercentagePlan()
	}
}

// buildPercentagePlans builds the plans of the rules of the flag, the default rule included.
func (f *InternalFlag) buildPercentagePlans() {
	if f.Rules != nil {
		for i := range *f.Rules {
			(*f.Rules)[i].buildPercentagePlan()
		}
	}

	if f.DefaultRule != nil {
		f.DefaultRule.buildPercentagePlan()
	}
}
