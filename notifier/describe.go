package notifier

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

const (
	fieldValueFormat = "%s: %t"
)

const (
	// maxRuleParts and maxPatchParts are the numbers of parts of the description of a rule and of a patch.
	maxRuleParts  = 5
	maxPatchParts = 3
)

// UpdatedByMetadataKey is the metadata key an external flag editor may set to who last changed a flag.
const UpdatedByMetadataKey = "updatedBy"

// MaxListedChanges is the number of changes ChangeList shows for one flag.
const MaxListedChanges = 50

// notAppliedInStep marks fields that scheduled rollout steps do not apply.
const notAppliedInStep = " (not applied by scheduled steps)"

var errImpossibleToDescribeChanges = errors.New("impossible to describe changes between flags of type")

type describer struct {
	// code formats a name or a value.
	code  func(string) string
	lines []string
	// inStep is true when describing a scheduled rollout step. A step is a partial update:
	// it only changes the fields it sets, and rules are merged field by field.
	inStep bool
}

// ruleKey identifies a rule by name, or by position when it has no name of its own.
type ruleKey struct {
	name     string
	position int
}

type indexedRules struct {
	rules map[ruleKey]flagdef.Rule
	order []ruleKey
}

// DescribeChanges returns one sentence per change between two versions of a flag,
// in the order the fields appear in a flag file. Names and values are formatted as
// markdown inline code.
// It describes every field of flag.InternalFlag and returns an error for any other flag type.
func DescribeChanges(before, after flagdef.Flag) ([]string, error) {
	return describeDiff(before, after, inlineCode)
}

// inlineCode wraps text in a code span whose fence is longer than any run of backticks in the text,
// padding with spaces when the text starts or ends with a backtick, as CommonMark specifies.
func inlineCode(text string) string {
	longest, run := 0, 0

	for _, r := range text {
		if r == '`' {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
	}

	if longest == 0 {
		return "`" + text + "`"
	}

	fence := strings.Repeat("`", longest+1)

	if strings.HasPrefix(text, "`") || strings.HasSuffix(text, "`") {
		text = " " + text + " "
	}

	return fence + text + fence
}

// DescribeChangesPlain is DescribeChanges without inline code, for destinations that cannot display it.
func DescribeChangesPlain(before, after flagdef.Flag) ([]string, error) {
	return describeDiff(before, after, func(text string) string { return text })
}

// internal returns the internal flag of a flag, wrapped or not; nil for a nil flag.
func internal(f flagdef.Flag) *flagdef.InternalFlag {
	if f == nil {
		return nil
	}

	return f.Internal()
}

func describeDiff(before, after flagdef.Flag, code func(string) string) ([]string, error) {
	b, afterFlag := internal(before), internal(after)
	if b == nil || afterFlag == nil {
		return nil, fmt.Errorf("%w %T and %T", errImpossibleToDescribeChanges, before, after)
	}

	d := &describer{code: code}
	d.flag(b, afterFlag)

	return d.lines, nil
}

// UpdatedBy returns the updatedBy metadata of a *flag.InternalFlag, or "" when it is missing, empty or not a string.
func UpdatedBy(f flagdef.Flag) string {
	internalFlag := internal(f)
	if internalFlag == nil {
		return ""
	}

	//nolint:errcheck // missing or non-string metadata defaults to empty string
	name, _ := internalFlag.GetMetadata()[UpdatedByMetadataKey].(string)

	return strings.TrimSpace(name)
}

// UpdatedBySuffix returns " by <name>" for a flag title when the flag says who changed it, and "" otherwise.
func UpdatedBySuffix(f flagdef.Flag) string {
	if name := UpdatedBy(f); name != "" {
		return " by " + name
	}

	return ""
}

func withoutUpdatedBy(metadata map[string]any) map[string]any {
	if _, ok := metadata[UpdatedByMetadataKey]; !ok {
		return metadata
	}

	filtered := maps.Clone(metadata)
	delete(filtered, UpdatedByMetadataKey)

	return filtered
}

// ChangeList renders changes one per line, each starting with bullet.
// It shows at most MaxListedChanges changes and, when maxLength is above zero,
// stays within maxLength characters. A last line counts the changes left out,
// and the list is empty when not even that line fits.
func ChangeList(changes []string, bullet string, maxLength int) string {
	for shown := min(len(changes), MaxListedChanges); ; shown-- {
		lines := make([]string, 0, shown+1)
		for _, change := range changes[:shown] {
			lines = append(lines, bullet+change)
		}

		if hidden := len(changes) - shown; hidden > 0 {
			noun := "changes"
			if hidden == 1 {
				noun = "change"
			}

			lines = append(lines, fmt.Sprintf("…and %d more %s", hidden, noun))
		}

		text := strings.Join(lines, "\n")
		if maxLength <= 0 || utf8.RuneCountInString(text) <= maxLength {
			return text
		}

		if shown == 0 {
			return ""
		}
	}
}

func (d *describer) addf(format string, args ...any) {
	d.lines = append(d.lines, fmt.Sprintf(format, args...))
}

func (d *describer) flag(before, after *flagdef.InternalFlag) {
	stepNote := ""
	if d.inStep {
		stepNote = notAppliedInStep
	}

	d.toggle("Flag", "disable", before.Disable, after.Disable, false, "disabled", "enabled")
	d.toggle("Event tracking", "trackEvents", before.TrackEvents, after.TrackEvents, true, "turned on", "turned off")
	d.text("Version", before.Version, after.Version, "")
	d.text("Bucketing key", before.BucketingKey, after.BucketingKey, stepNote)
	mapChanges(d, "Variation", before.GetVariations(), after.GetVariations(), readablePtr, "")
	d.targeting(before.GetRules(), after.GetRules())
	d.defaultRule(before.DefaultRule, after.DefaultRule)
	d.experimentation(before.Experimentation, after.Experimentation)

	if d.inStep {
		if ReadableValue(before.Scheduled) != ReadableValue(after.Scheduled) {
			d.addf("Scheduled rollout changed%s", notAppliedInStep)
		}
	} else {
		d.scheduled(before.Scheduled, after.Scheduled)
	}

	oldMetadata, newMetadata := withoutUpdatedBy(before.GetMetadata()), withoutUpdatedBy(after.GetMetadata())
	mapChanges(d, "Metadata", oldMetadata, newMetadata, ReadableValue, stepNote)

	oldSpans, newSpans := spanLists(before.SpanAttributes), spanLists(after.SpanAttributes)
	mapChanges(d, "Span attributes", oldSpans, newSpans, identity, stepNote)
}

// readableKey is a metadata key as the changelog shows it: as it is when it has only letters, digits and the
// punctuation of names, quoted and escaped (as the values of the metadata are) when it has anything else, such as a
// backtick or a new line.
func readableKey(key string) string {
	for _, r := range key {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("._-:/ ", r) {
			return ReadableValue(key)
		}
	}

	return key
}

// spanLists is the lists of a span attribute entry by list name, joined; the empty lists are left out.
func spanLists(lists *spanattr.AttributeLists) map[string]string {
	out := map[string]string{}

	if lists == nil {
		return out
	}

	if len(lists.RequestHeaders) > 0 {
		out["requestHeaders"] = strings.Join(lists.RequestHeaders, ", ")
	}

	if len(lists.FlagMetadata) > 0 {
		keys := make([]string, len(lists.FlagMetadata))
		for i, key := range lists.FlagMetadata {
			keys[i] = readableKey(key)
		}

		out["flagMetadata"] = strings.Join(keys, ", ")
	}

	return out
}

func identity(value string) string { return value }

// toggle describes an optional boolean. Setting or removing it without changing its
// effective value is still a change to the flag file, so it gets its own sentence.
func (d *describer) toggle(subject, field string, before, after *bool, defaultValue bool, onTrue, onFalse string) {
	oldValue, newValue := derefBool(before, defaultValue), derefBool(after, defaultValue)
	if d.inStep && before != after && (before == nil || after == nil) {
		// A scheduled step sets the value at its date, whatever the default is,
		// and leaves it alone when the field is absent.
		if after == nil {
			d.addf("%s: %s no longer set", subject, d.code(fmt.Sprintf(fieldValueFormat, field, *before)))

			return
		}

		oldValue = !newValue
	}

	switch {
	case oldValue != newValue && newValue:
		d.addf("%s %s", subject, onTrue)
	case oldValue != newValue:
		d.addf("%s %s", subject, onFalse)
	case before == nil && after != nil:
		d.addf("%s: %s added (already the default)", subject, d.code(fmt.Sprintf(fieldValueFormat, field, *after)))
	case before != nil && after == nil:
		d.addf("%s: %s removed (already the default)", subject, d.code(fmt.Sprintf(fieldValueFormat, field, *before)))
	}
}

func (d *describer) text(label string, before, after *string, note string) {
	switch {
	case equalPtr(before, after):
	case before == nil:
		d.addf("%s set to %s%s", label, d.code(*after), note)
	case after == nil && d.inStep:
		d.addf("%s no longer set%s", label, note)
	case after == nil:
		d.addf("%s removed (was %s)%s", label, d.code(*before), note)
	default:
		d.addf("%s changed from %s to %s%s", label, d.code(*before), d.code(*after), note)
	}
}

// mapChanges describes the entries added, removed or changed in a map field such as variations or metadata.
func mapChanges[V any](desc *describer, subject string, before, after map[string]V, value func(V) string, note string) {
	for _, key := range unionKeys(before, after) {
		oldValue, inBefore := before[key]
		newValue, inAfter := after[key]

		name := subject + " " + desc.code(key)
		switch {
		case !inBefore && desc.inStep:
			desc.addf("%s set to %s%s", name, desc.code(value(newValue)), note)
		case !inBefore:
			desc.addf("%s added: %s%s", name, desc.code(value(newValue)), note)
		case !inAfter && desc.inStep:
			desc.addf("%s no longer set%s", name, note)
		case !inAfter:
			desc.addf("%s removed (was %s)%s", name, desc.code(value(oldValue)), note)
		case value(oldValue) != value(newValue):
			desc.addf("%s changed from %s to %s%s", name, desc.code(value(oldValue)), desc.code(value(newValue)), note)
		}
	}
}

// targeting pairs rules by name, so inserting a rule does not show every later rule as changed.
// Rules without a name, or sharing a name with an earlier rule, are paired by position.
func (d *describer) targeting(before, after []flagdef.Rule) {
	b, afterRules := indexRules(before), indexRules(after)

	renamed := map[ruleKey]ruleKey{}
	if !d.inStep {
		renamed = findRenames(b, afterRules)
	}

	for _, key := range afterRules.order {
		newRule := afterRules.rules[key]
		if oldKey, ok := renamed[key]; ok {
			d.addf("Targeting rule %s renamed to %s", d.ruleLabel(oldKey), d.ruleLabel(key))

			continue
		}

		oldRule, existed := b.rules[key]

		label := "Targeting rule " + d.ruleLabel(key)
		switch {
		case d.inStep && existed:
			d.patchChange(label, oldRule, newRule)
		case d.inStep:
			d.addf("%s updated with %s", label, d.describePatch(newRule))
		case existed:
			d.rule(label, oldRule, newRule, false)
		default:
			d.addf("%s added: %s", label, d.describeRule(newRule))
		}
	}

	d.removedRules(b, afterRules, renamed)
	d.reorderedRules(b, afterRules)
}

// removedRules describes the rules of b that afterRules does not have any more, and that were not renamed.
func (d *describer) removedRules(b, afterRules indexedRules, renamed map[ruleKey]ruleKey) {
	renamedFrom := make(map[ruleKey]bool, len(renamed))
	for _, oldKey := range renamed {
		renamedFrom[oldKey] = true
	}

	for _, key := range b.order {
		if _, kept := afterRules.rules[key]; kept || renamedFrom[key] {
			continue
		}

		if d.inStep {
			d.addf("Targeting rule %s no longer changed", d.ruleLabel(key))
		} else {
			d.addf("Targeting rule %s removed", d.ruleLabel(key))
		}
	}
}

// reorderedRules describes a new order of the rules that both b and a have.
func (d *describer) reorderedRules(b, a indexedRules) {
	// Rules are evaluated in order, and steps append new rules in order, so a new order can change the result.
	keptBefore, keptAfter := keptKeys(b.order, a.rules), keptKeys(a.order, b.rules)
	if !slices.Equal(keptBefore, keptAfter) {
		labels := make([]string, 0, len(a.order))
		for _, key := range a.order {
			labels = append(labels, d.ruleLabel(key))
		}

		d.addf("Targeting rules reordered: %s", strings.Join(labels, ", "))
	}
}

// rule describes the changes to one rule. The default rule has no query and cannot be
// disabled, but both fields can still be written in the flag file.
func (d *describer) rule(label string, before, after flagdef.Rule, isDefault bool) {
	ignored := ""
	if isDefault {
		ignored = " (ignored for the default rule)"

		d.text(label+" name", before.Name, after.Name, "")
	}

	oldQuery, newQuery := derefString(before.Query), derefString(after.Query)
	switch {
	case oldQuery == newQuery:
	case isDefault && newQuery == "":
		d.addf("%s query removed (was %s)%s", label, d.code(oldQuery), ignored)
	case isDefault:
		d.addf("%s query set to %s%s", label, d.code(newQuery), ignored)
	case oldQuery == "":
		d.addf("%s now matches %s (was matching everyone)", label, d.code(newQuery))
	case newQuery == "":
		d.addf("%s now matches everyone (was %s)", label, d.code(oldQuery))
	default:
		d.addf("%s now matches %s (was %s)", label, d.code(newQuery), d.code(oldQuery))
	}

	if oldServe, newServe := d.describeServe(&before), d.describeServe(&after); oldServe != newServe {
		stillDisabled := ""
		if !isDefault && before.IsDisable() && after.IsDisable() {
			stillDisabled = " (the rule is disabled)"
		}

		d.addf("%s now serves %s (was %s)%s", label, newServe, oldServe, stillDisabled)
	}

	d.unusedFields(label, before, after)
	d.text(label+" onError", before.OnError, after.OnError, "")
	d.toggle(label, "disable", before.Disable, after.Disable, false, "disabled"+ignored, "enabled"+ignored)
}

// unusedFields describes changes to fields a rule does not serve from, before or after the change.
// Rule.Evaluate uses the first of progressive rollout, percentages and variation that is set.
func (d *describer) unusedFields(label string, before, after flagdef.Rule) {
	percentagesUnused := func(r flagdef.Rule) bool { return r.ProgressiveRollout != nil || len(r.GetPercentages()) == 0 }
	variationUnused := func(r flagdef.Rule) bool { return r.ProgressiveRollout != nil || len(r.GetPercentages()) > 0 }

	oldPercentages, newPercentages := ReadableValue(before.Percentages), ReadableValue(after.Percentages)
	if oldPercentages != newPercentages && percentagesUnused(before) && percentagesUnused(after) {
		d.addf("%s percentages changed from %s to %s (not used: %s)",
			label, d.code(oldPercentages), d.code(newPercentages), unusedReason(after, "percentages"))
	}

	oldVariation, newVariation := ReadableValue(before.VariationResult), ReadableValue(after.VariationResult)
	if oldVariation != newVariation && variationUnused(before) && variationUnused(after) {
		d.addf("%s variation changed from %s to %s (not used: %s)",
			label, d.code(oldVariation), d.code(newVariation), unusedReason(after, "variation"))
	}
}

func unusedReason(rule flagdef.Rule, field string) string {
	switch {
	case rule.ProgressiveRollout != nil:
		return "the rule serves a progressive rollout"
	case field == "variation":
		return "the rule serves percentages"
	default:
		return "empty percentages are ignored"
	}
}

// patchChange describes a rule a scheduled step already updated, and now updates differently.
func (d *describer) patchChange(label string, before, after flagdef.Rule) {
	if oldPatch, newPatch := d.describePatch(before), d.describePatch(after); oldPatch != newPatch {
		d.addf("%s now updated with %s (was %s)", label, newPatch, oldPatch)
	}
}

func (d *describer) defaultRule(before, after *flagdef.Rule) {
	switch {
	case before == nil && after == nil:
	case d.inStep && before == nil:
		d.addf("Default rule updated with %s", d.describePatch(*after))
	case d.inStep && after == nil:
		d.addf("Default rule no longer changed")
	case d.inStep:
		d.patchChange("Default rule", *before, *after)
	case before == nil:
		d.addf("Default rule set to serve %s", d.describeServe(after))
	case after == nil:
		d.addf("Default rule removed (was serving %s)", d.describeServe(before))
	default:
		d.rule("Default rule", *before, *after, true)
	}
}

func (d *describer) experimentation(before, after *flagdef.ExperimentationRollout) {
	if d.inStep {
		// Steps set the start and the end separately, keeping the flag's other date.
		var oldStart, oldEnd, newStart, newEnd *flagspec.UTCTime
		if before != nil {
			oldStart, oldEnd = before.Start, before.End
		}

		if after != nil {
			newStart, newEnd = after.Start, after.End
		}

		d.stepDate("Experimentation start", oldStart, newStart)
		d.stepDate("Experimentation end", oldEnd, newEnd)

		return
	}

	oldWindow, newWindow := describeWindow(before), describeWindow(after)
	switch {
	case oldWindow == newWindow:
	case before == nil:
		d.addf("Experimentation scheduled %s", newWindow)
	case after == nil:
		d.addf("Experimentation removed (was %s)", oldWindow)
	default:
		d.addf("Experimentation now runs %s (was %s)", newWindow, oldWindow)
	}
}

func (d *describer) stepDate(label string, before, after *flagspec.UTCTime) {
	switch {
	case before == nil && after == nil:
	case before == nil:
		d.addf("%s set to %s", label, formatDate(after.Time))
	case after == nil:
		d.addf("%s no longer set", label)
	case formatDate(before.Time) != formatDate(after.Time):
		d.addf("%s changed from %s to %s", label, formatDate(before.Time), formatDate(after.Time))
	}
}

// scheduled pairs scheduled rollout steps by date, the order they are applied in, so adding a step
// does not show every later step as changed. Steps left unpaired on both sides are paired by
// position and read as moved; steps without a date are paired by position.
func (d *describer) scheduled(before, after *[]flagdef.ScheduledStep) {
	b, afterSteps := derefSlice(before), derefSlice(after)

	pairs := pairSteps(b, afterSteps)
	for afterIdx := range afterSteps {
		i, paired := pairs[afterIdx]
		if !paired {
			content := "no changes"
			if lines := d.stepLines(&flagdef.InternalFlag{}, &afterSteps[afterIdx].InternalFlag); len(lines) > 0 {
				content = strings.Join(lines, "; ")
			}

			d.addf("Scheduled step %s added: %s", stepLabel(&afterSteps[afterIdx], afterIdx), content)

			continue
		}

		if oldDate, newDate := stepDate(&b[i], i), stepDate(&afterSteps[afterIdx], afterIdx); oldDate != newDate {
			d.addf("Scheduled step moved from %s to %s", oldDate, newDate)
		}

		for _, line := range d.stepLines(&b[i].InternalFlag, &afterSteps[afterIdx].InternalFlag) {
			d.addf("Scheduled step %s: %s", stepLabel(&afterSteps[afterIdx], afterIdx), line)
		}
	}

	kept := make(map[int]bool, len(pairs))
	for _, i := range pairs {
		kept[i] = true
	}

	for i := range b {
		if !kept[i] {
			d.addf("Scheduled step %s removed", stepLabel(&b[i], i))
		}
	}
}

// pairSteps maps each step of after to the step of before it replaces.
func pairSteps(before, after []flagdef.ScheduledStep) map[int]int {
	key := func(steps []flagdef.ScheduledStep, index int) string {
		if steps[index].Date == nil {
			return "#" + strconv.Itoa(index)
		}

		return steps[index].Date.UTC().Format(time.RFC3339Nano)
	}

	byKey := map[string][]int{}
	for i := range before {
		byKey[key(before, i)] = append(byKey[key(before, i)], i)
	}

	pairs := map[int]int{}

	var unpairedAfter []int

	for afterIdx := range after {
		k := key(after, afterIdx)
		if candidates := byKey[k]; len(candidates) > 0 {
			pairs[afterIdx], byKey[k] = candidates[0], candidates[1:]

			continue
		}

		unpairedAfter = append(unpairedAfter, afterIdx)
	}

	kept := make(map[int]bool, len(pairs))
	for _, i := range pairs {
		kept[i] = true
	}

	var unpairedBefore []int

	for i := range before {
		if !kept[i] {
			unpairedBefore = append(unpairedBefore, i)
		}
	}

	for n := range min(len(unpairedBefore), len(unpairedAfter)) {
		pairs[unpairedAfter[n]] = unpairedBefore[n]
	}

	return pairs
}

// stepLines describes the changes a scheduled step makes, as a partial update.
func (d *describer) stepLines(before, after *flagdef.InternalFlag) []string {
	step := &describer{code: d.code, inStep: true}
	step.flag(before, after)

	return step.lines
}

// describeRule describes a targeting rule as a whole, for a rule that was just added.
func (d *describer) describeRule(rule flagdef.Rule) string {
	text := "serves " + d.describeServe(&rule)
	if query := derefString(rule.Query); query != "" {
		text += " when " + d.code(query)
	}

	if rule.IsDisable() {
		text += " (disabled)"
	}

	return text
}

// describeServe says what a rule serves, using the same precedence as Rule.Evaluate.
func (d *describer) describeServe(rule *flagdef.Rule) string {
	switch {
	case rule.ProgressiveRollout != nil:
		return d.describeProgressive(rule.ProgressiveRollout)
	case len(rule.GetPercentages()) > 0:
		return strings.Join(d.percentageParts(rule.GetPercentages(), false), ", ")
	case rule.VariationResult != nil:
		return d.code(rule.GetVariationResult())
	default:
		return "no variation"
	}
}

// describePatch lists the fields a scheduled step sets on a rule, as Rule.MergeRules applies them.
func (d *describer) describePatch(rule flagdef.Rule) string {
	parts := make([]string, 0, maxRuleParts)
	if rule.Query != nil {
		parts = append(parts, "query "+d.code(*rule.Query))
	}

	if rule.VariationResult != nil {
		parts = append(parts, "variation "+d.code(*rule.VariationResult))
	}

	parts = append(parts, d.percentageParts(rule.GetPercentages(), true)...)
	if rule.ProgressiveRollout != nil {
		parts = append(parts, d.describeProgressive(rule.ProgressiveRollout))
	}

	if rule.Disable != nil {
		parts = append(parts, d.code(fmt.Sprintf("disable: %t", *rule.Disable)))
	}

	if rule.OnError != nil {
		parts = append(parts, d.code("onError: "+*rule.OnError))
	}

	if len(parts) == 0 {
		return "nothing"
	}

	return strings.Join(parts, ", ")
}

// percentageParts describes each variation's percentage, sorted by name.
// In a scheduled step a negative percentage removes the variation, so it reads as removed.
func (d *describer) percentageParts(percentages map[string]float64, inPatch bool) []string {
	parts := make([]string, 0, len(percentages))
	for _, name := range slices.Sorted(maps.Keys(percentages)) {
		if inPatch && percentages[name] < 0 {
			parts = append(parts, d.code(name)+" removed from the percentages")
		} else {
			parts = append(parts, d.code(name)+" "+formatNumber(percentages[name])+"%")
		}
	}

	return parts
}

func (d *describer) describeProgressive(rollout *flagdef.ProgressiveRollout) string {
	step := func(rolloutStep *flagdef.ProgressiveRolloutStep) string {
		if rolloutStep == nil {
			return "an unset step"
		}

		parts := make([]string, 0, maxPatchParts)
		if rolloutStep.Variation != nil {
			parts = append(parts, d.code(*rolloutStep.Variation))
		}

		if rolloutStep.Percentage != nil {
			parts = append(parts, formatNumber(*rolloutStep.Percentage)+"%")
		}

		if rolloutStep.Date != nil {
			parts = append(parts, "on "+formatDate(rolloutStep.Date.Time))
		}

		if len(parts) == 0 {
			return "an unset step"
		}

		return strings.Join(parts, " ")
	}

	return fmt.Sprintf("a progressive rollout from %s to %s", step(rollout.Initial), step(rollout.End))
}

func describeWindow(window *flagdef.ExperimentationRollout) string {
	if window == nil {
		return ""
	}

	switch {
	case window.Start != nil && window.End != nil:
		return "from " + formatDate(window.Start.Time) + " to " + formatDate(window.End.Time)
	case window.Start != nil:
		return "from " + formatDate(window.Start.Time)
	case window.End != nil:
		return "until " + formatDate(window.End.Time)
	default:
		return "with no dates"
	}
}

// stepLabel names a scheduled step by its date, or by its position when it has none.
func stepLabel(step *flagdef.ScheduledStep, index int) string {
	if step.Date == nil {
		return stepDate(step, index)
	}

	return "on " + stepDate(step, index)
}

func stepDate(step *flagdef.ScheduledStep, index int) string {
	if step.Date == nil {
		return "#" + strconv.Itoa(index+1)
	}

	return formatDate(step.Date.Time)
}

func (d *describer) ruleLabel(key ruleKey) string {
	if key.name == "" {
		return "#" + strconv.Itoa(key.position)
	}

	return d.code(key.name)
}

func indexRules(rules []flagdef.Rule) indexedRules {
	index := indexedRules{order: make([]ruleKey, 0, len(rules)), rules: make(map[ruleKey]flagdef.Rule, len(rules))}
	for i, rule := range rules {
		key := ruleKey{name: derefString(rule.Name)}
		if _, taken := index.rules[key]; key.name == "" || taken {
			key = ruleKey{position: i + 1}
		}

		index.order = append(index.order, key)
		index.rules[key] = rule
	}

	return index
}

// findRenames returns, for each new rule key, the old key of a rule that only changed its name:
// same position, same content, and neither key present on the other side.
func findRenames(before, after indexedRules) map[ruleKey]ruleKey {
	renames := map[ruleKey]ruleKey{}

	for i, newKey := range after.order {
		if i >= len(before.order) {
			break
		}

		oldKey := before.order[i]
		if _, ok := before.rules[newKey]; ok {
			continue
		}

		if _, ok := after.rules[oldKey]; ok {
			continue
		}

		if withoutName(before.rules[oldKey]) == withoutName(after.rules[newKey]) {
			renames[newKey] = oldKey
		}
	}

	return renames
}

func withoutName(rule flagdef.Rule) string {
	rule.Name = nil

	return ReadableValue(rule)
}

// keptKeys returns the keys of order that are also in other, keeping their order.
func keptKeys(order []ruleKey, other map[ruleKey]flagdef.Rule) []ruleKey {
	kept := make([]ruleKey, 0, len(order))
	for _, key := range order {
		if _, ok := other[key]; ok {
			kept = append(kept, key)
		}
	}

	return kept
}

// formatDate shows a date to the minute, with seconds only when it has them,
// so two different dates never read the same.
func formatDate(t time.Time) string {
	t = t.UTC()
	if t.Second() == 0 && t.Nanosecond() == 0 {
		return t.Format("2006-01-02 15:04 UTC")
	}

	return t.Format("2006-01-02 15:04:05.999999999 UTC")
}

func formatNumber(n float64) string {
	return strconv.FormatFloat(n, 'f', -1, 64)
}

func readablePtr(value *any) string {
	if value == nil {
		return ReadableValue(nil)
	}

	return ReadableValue(*value)
}

func unionKeys[V any](a, b map[string]V) []string {
	keys := slices.Collect(maps.Keys(a))
	for key := range b {
		if _, ok := a[key]; !ok {
			keys = append(keys, key)
		}
	}

	slices.Sort(keys)

	return keys
}

func equalPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}

	return *a == *b
}

func derefBool(p *bool, fallback bool) bool {
	if p == nil {
		return fallback
	}

	return *p
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}

	return *p
}

func derefSlice[T any](s *[]T) []T {
	if s == nil {
		return nil
	}

	return *s
}
