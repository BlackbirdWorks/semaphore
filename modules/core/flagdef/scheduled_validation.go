package flagdef

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
)

var errIncompleteMergedRollout = errors.New("the progressive rollout is incomplete once the steps are applied")

// validateScheduledRollouts refuses a scheduled step that leaves a progressive rollout that cannot be evaluated. A
// step may bring one half of a rollout (its initial or its end) and complete a rollout that the flag, or an earlier
// step, started, so the flag is validated as it is once the steps up to each date are merged, in the order the
// evaluation applies them. The steps that share a date are applied together: no evaluation sees the state between
// them. Only the rules a step names (and the default rule when it holds a rollout) are judged, so a flag is not
// refused for a rollout it already held before the steps. The error names the index of the last step of the group.
func (f *InternalFlag) validateScheduledRollouts() error {
	if f.Scheduled == nil {
		return nil
	}

	steps := *f.Scheduled
	order := make([]int, 0, len(steps))

	for i := range steps {
		if steps[i].Date != nil {
			order = append(order, i)
		}
	}

	slices.SortStableFunc(order, func(a, b int) int { return steps[a].Date.Compare(steps[b].Date.Time) })

	if len(order) == 0 {
		return nil
	}

	merged := f.DeepCopy()
	touched := touchedRules{names: map[string]struct{}{}}

	for pos, index := range order {
		merged.applyScheduledStep(&steps[index])
		touched.add(&steps[index])

		if pos+1 < len(order) && steps[order[pos+1]].Date.Equal(steps[index].Date.Time) {
			continue
		}

		err := merged.checkTouchedRollouts(&touched)
		if err != nil {
			return fmt.Errorf("scheduledRollout[%d]: %w", index, err)
		}
	}

	return nil
}

// touchedRules is what the steps applied so far named: the default rule, the targeting rules by name, and whether one
// of them came without a name.
type touchedRules struct {
	names       map[string]struct{}
	defaultRule bool
	unnamed     bool
}

func (t *touchedRules) add(step *ScheduledStep) {
	if step.DefaultRule != nil && step.DefaultRule.ProgressiveRollout != nil {
		t.defaultRule = true
	}

	for _, rule := range step.GetRules() {
		if name := rule.GetName(); name != "" {
			t.names[name] = struct{}{}
		} else {
			t.unnamed = true
		}
	}
}

func (t *touchedRules) has(rule *Rule) bool {
	name := rule.GetName()
	if name == "" {
		return t.unnamed
	}

	_, ok := t.names[name]

	return ok
}

// checkTouchedRollouts checks the rollouts of the rules that the steps named, as the flag holds them after the steps.
// A disabled targeting rule is never evaluated, so it is not judged.
func (f *InternalFlag) checkTouchedRollouts(touched *touchedRules) error {
	if touched.defaultRule {
		err := f.GetDefaultRule().checkRolloutComplete(f.GetVariations())
		if err != nil {
			return fmt.Errorf("defaultRule: %w", err)
		}
	}

	rules := f.GetRules()
	for i := range rules {
		rule := &rules[i]
		if rule.IsDisable() || !touched.has(rule) {
			continue
		}

		err := rule.checkRolloutComplete(f.GetVariations())
		if err != nil {
			return fmt.Errorf("%s: %w", ruleLabel(i, rule), err)
		}
	}

	return nil
}

// checkRolloutComplete refuses a progressive rollout that lacks a half, or a date or a variation of a half, which no
// evaluation of the rule can serve, and the rollout that the rule validation refuses.
func (r *Rule) checkRolloutComplete(variations map[string]*any) error {
	if r == nil || r.ProgressiveRollout == nil {
		return nil
	}

	rollout := r.ProgressiveRollout
	if !rollout.complete() {
		return errIncompleteMergedRollout
	}

	return r.validateProgressiveRollout(variations)
}

// complete reports whether both steps exist with a date and a variation (the order of the dates is not judged: a
// reversed rollout is a warning, see rulesWarnings).
func (p *ProgressiveRollout) complete() bool {
	return p.Initial != nil && p.Initial.Date != nil && p.Initial.Variation != nil &&
		p.End != nil && p.End.Date != nil && p.End.Variation != nil
}

// touchedRolloutWarnings lists the progressive rollouts of the rules that the steps applied so far named, as the flag
// holds them after those steps, whose end date is not after the initial date: a step that brings one date can reverse
// a rollout whose other date the flag, or an earlier step, holds. A flag without steps gets the same warning for the
// rollout it holds (see rulesWarnings), so the merged result is treated the same way: it loads, with a warning.
func (f *InternalFlag) touchedRolloutWarnings(prefix string, touched *touchedRules) []string {
	var out []string

	if touched.defaultRule {
		out = appendReversedRollout(out, prefix+"defaultRule", f.DefaultRule)
	}

	rules := f.GetRules()
	for i := range rules {
		if touched.has(&rules[i]) {
			out = appendReversedRollout(out, prefix+"targeting["+strconv.Itoa(i)+"]", &rules[i])
		}
	}

	return out
}
