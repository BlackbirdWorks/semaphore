package flagdef

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/internalerror"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

var (
	errNoDefaultTargetingFor   = errors.New("no default targeting for the flag")
	errNilValueForVariation    = errors.New("nil value for variation")
	errAllVariationsShouldHave = errors.New("all variations should have the same type")
	errNoVariationAvailable    = errors.New("no variation available")
	errMissingDefaultRule      = errors.New("missing default rule")
	errStepSpanAttributes      = errors.New("span attributes cannot change in a scheduled step")
	errDuplicatedRuleName      = errors.New("duplicated rule name")
	errInvalidBucketingKey     = errors.New("invalid bucketing key")
	errNonFiniteNumber         = errors.New("a number that JSON cannot carry (NaN or infinity)")
	errNonStringKey            = errors.New("a map key that JSON cannot carry (only a string or an integer can be one)")
	errUnencodable             = errors.New("a value that JSON cannot carry")
)

const (
	// PercentageMultiplier is the factor that converts percentages into whole buckets.
	PercentageMultiplier = float64(1000)
)

// InternalFlag is the internal representation of a flag when using semaphore.
// All the flags in your configuration files can have different format but will be
// converted into an InternalFlag to be used in the library.
type InternalFlag struct {
	// Variations are all the variations available for this flag. You can have as many variation as needed.
	Variations *map[string]*any `json:"variations,omitzero" toml:"variations,omitempty" yaml:"variations,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Rules is the list of Rule for this flag.
	// This an optional field.
	Rules *[]Rule `json:"targeting,omitzero" toml:"targeting,omitempty" yaml:"targeting,omitempty"`

	// BucketingKey defines a source for a dynamic targeting key
	BucketingKey *string `json:"bucketingKey,omitzero" toml:"bucketingKey,omitempty" yaml:"bucketingKey,omitempty"`

	// DefaultRule is the originalRule applied after checking that any other rules
	// matched the user.
	DefaultRule *Rule `json:"defaultRule,omitzero" toml:"defaultRule,omitempty" yaml:"defaultRule,omitempty"`

	// Experimentation is your struct to configure an experimentation, it will allow you to configure a start date and
	// an end date for your flag.
	// When the experimentation is not running, the flag will serve the default value.
	Experimentation *ExperimentationRollout `json:"experimentation,omitzero" toml:"experimentation,omitempty" yaml:"experimentation,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Scheduled is your struct to configure an update on some fields of your flag over time.
	// You can add several steps that updates the flag, this is typically used if you want to gradually add more user
	// in your flag.
	Scheduled *[]ScheduledStep `json:"scheduledRollout,omitzero" toml:"scheduledRollout,omitempty" yaml:"scheduledRollout,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// TrackEvents is false if you don't want to export the data in your data exporter.
	// Default value is true
	TrackEvents *bool `json:"trackEvents,omitempty" toml:"trackEvents,omitempty" yaml:"trackEvents,omitempty"`

	// Disable is true if the flag is disabled.
	Disable *bool `json:"disable,omitempty" toml:"disable,omitempty" yaml:"disable,omitempty"`

	// Version (optional) This field contains the version of the flag.
	// The version is manually managed when you configure your flags, and it is used to display the information
	// in the notifications and data collection.
	Version *string `json:"version,omitzero" toml:"version,omitempty" yaml:"version,omitempty"`

	// Metadata is a field containing information about your flag such as an issue tracker link, a description, etc ...
	Metadata *map[string]any `json:"metadata,omitzero" toml:"metadata,omitempty" yaml:"metadata,omitempty"`

	// SpanAttributes (optional) adds request headers and flag metadata keys to the spans of the evaluations of this
	// flag, to the ones that the bootstrap configuration names. It never removes any of them. It is a setting of the
	// relay: it is not part of the JSON form of the flag (the flag configuration, the flag change hashes and the ETag
	// of the clients), and a change of it alone is not a change that a client can see.
	SpanAttributes *spanattr.AttributeLists `json:"-" yaml:"spanAttributes,omitempty"`

	// outcomes is the metadata of every answer of the flag, built when the flag is validated. Derived data, see
	// [OutcomeMetadata]: it is not part of the definition, so the comparison of two flags (see [InternalFlag.Equal])
	// leaves it out.
	outcomes *OutcomeMetadata
}

// Value is returning the Value associate to the flag.
func (f *InternalFlag) Value(
	flagName string,
	evaluationCtx ffcontext.Context,
	flagContext Context,
) (any, ResolutionDetails) {
	// if the evaluation context is nil, we create a new one with an empty key
	// this is to avoid any nil pointer exception.
	if evaluationCtx == nil {
		evaluationCtx = ffcontext.NewEvaluationContext("")
	}

	// The Service owns the caches of the evaluation: a Context without one is a wiring mistake, reported
	// as an error instead of silently evaluating with a throwaway Service.
	svc := flagContext.Service
	if svc == nil {
		return flagContext.DefaultSdkValue, ResolutionDetails{
			Variant:      VariationSDKDefault,
			Reason:       ReasonError,
			ErrorCode:    ErrorCodeGeneral,
			ErrorMessage: errNoService.Error(),
		}
	}

	// The enrichment is applied first: its currentDateTime is the date of the evaluation (scheduled
	// steps, experimentation and progressive rollout). The caller's context must not be modified
	// (it can be shared by concurrent evaluations), so we work on an enriched view of it.
	if len(flagContext.EvaluationContextEnrichment) > 0 {
		evaluationCtx = NewEnrichedContext(evaluationCtx, flagContext.EvaluationContextEnrichment)
	}

	// The date is only read (from the context, else the clock) by the flags that depend on it.
	var evaluationDate time.Time
	if f.Scheduled != nil || f.Experimentation != nil {
		evaluationDate = svc.evaluationDate(evaluationCtx)
	}

	flag, err := f.applyScheduledRolloutSteps(svc, evaluationDate)
	if err != nil {
		return flagContext.DefaultSdkValue, ResolutionDetails{
			Variant:      VariationSDKDefault,
			Reason:       ReasonError,
			ErrorCode:    ErrorCodeGeneral,
			ErrorMessage: err.Error(),
		}
	}

	key, keyError := flag.GetBucketingKeyValue(evaluationCtx)
	if keyError != nil {
		answer := f.failedAnswer(ErrorCodeTargetingKeyMissing, keyError)
		f.markEffective(flag, evaluationDate, &answer)

		return flagContext.DefaultSdkValue, answer
	}

	if flag.IsDisable() || flag.isExperimentationOver(evaluationDate) {
		metadata, shared := f.baseMetadata()

		answer := ResolutionDetails{
			Variant:        VariationSDKDefault,
			Reason:         ReasonDisabled,
			Cacheable:      f.isCacheable(),
			Metadata:       metadata,
			MetadataShared: shared,
		}
		f.markEffective(flag, evaluationDate, &answer)

		return flagContext.DefaultSdkValue, answer
	}

	variationSelection, err := flag.selectVariation(svc, flagName, key, evaluationCtx, &flagContext)
	if err != nil {
		answer := flag.failedAnswer(ErrorFlagConfiguration, err)
		f.markEffective(flag, evaluationDate, &answer)

		return flagContext.DefaultSdkValue, answer
	}

	value := flag.GetVariationValue(variationSelection.name)
	ruleName := variationSelection.ruleName

	metadata, shared, aliased := answerMetadataOf(f, flag, variationSelection.ruleIndex, ruleName)

	if f.servesOwnedCopy(flag) {
		// a flag with scheduled steps is evaluated as a memoized (shared, read-only) flag built from the steps that are
		// due, or as the flag itself when none is: the rule name is shared with it, and the caller owns the value it
		// receives, as it did when the flag was copied at each evaluation (the callers rely on it, see
		// flagruntime.sharesFlagValue).
		if ruleName != nil {
			name := *ruleName
			ruleName = &name
		}

		value = cloneVariationValue(value)
	}

	answer := ResolutionDetails{
		Variant:   variationSelection.name,
		Reason:    variationSelection.reason,
		RuleIndex: variationSelection.ruleIndex,
		RuleName:  ruleName,
		Cacheable: variationSelection.cacheable,
		Metadata:  metadata,

		MetadataShared:  shared,
		MetadataAliased: aliased,
		SegmentStatus:   variationSelection.segmentStatus,
	}
	f.markEffective(flag, evaluationDate, &answer)

	return value, answer
}

// selectEvaluationReason is choosing which reason has been chosen for the evaluation.
func selectEvaluationReason(
	hasRule, targetingMatch, isDynamic, isDefaultRule bool,
) ResolutionReason {
	if hasRule && targetingMatch {
		if isDynamic {
			return ReasonTargetingMatchSplit
		}

		return ReasonTargetingMatch
	}

	if isDefaultRule {
		if isDynamic {
			return ReasonSplit
		}

		if hasRule {
			return ReasonDefault
		}

		return ReasonStatic
	}

	return ReasonUnknown
}

// validateVariationTypes checks that all the variations have a value and the same type.
func validateVariationTypes(variations map[string]*any) error {
	expectedVarType := ""
	typeKnown := false

	for _, name := range slices.Sorted(maps.Keys(variations)) {
		value := variations[name]
		if value == nil {
			return fmt.Errorf("%w: %s", errNilValueForVariation, name)
		}

		err := unservable(*value)
		if err != nil {
			return fmt.Errorf("variation %s: %w", name, err)
		}

		currentType := evalcore.JSONTypeExtractor(*value)

		if !typeKnown {
			expectedVarType = currentType
			typeKnown = true

			continue
		}

		if currentType != expectedVarType {
			return errAllVariationsShouldHave
		}
	}

	return nil
}

// unservable is why value cannot be put in an answer, or nil when it can: a NaN or an infinity (a YAML flag file spells
// them .nan, .inf; a TOML one nan, inf), or a map in a list or a map with a key that JSON cannot write as the name of a
// member (YAML reads {~: a}, {true: a} and {1.5: a} as such a map; an integer key is written as its digits). An answer
// that carries one cannot be encoded, and one such flag would make the answers that hold every flag of its set fail.
// One walk finds both.
func unservable(value any) error {
	switch typed := value.(type) {
	case float64:
		return finiteOrErr(typed)
	case float32:
		return finiteOrErr(float64(typed))
	case []any:
		return anyUnservable(slices.Values(typed))
	case map[string]any:
		return anyUnservable(maps.Values(typed))
	case map[any]any:
		// YAML gives a map with only string keys as map[string]any: this one has a key of another kind
		return anyKeysUnservable(typed)
	case nil, bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return nil
	}

	return unencodable(value)
}

// unencodable is the error of a value of a kind that no reader gives (a date, a typed list or map, a pointer: a value
// built in code, or a date that the readers keep as it is) that the encoder of the answers refuses, and nil when the
// encoder writes it.
func unencodable(value any) error {
	_, err := jsonkit.Marshal(value)
	if err != nil {
		return errUnencodable
	}

	return nil
}

// anyKeysUnservable is why a map with keys of any kind cannot be put in an answer: a key that the encoder cannot write
// as the name of a member (the encoder writes an integer as its digits and a timestamp, which YAML reads from an
// unquoted date, as its text; a null, a boolean and a float are not written; the encoder decides for a kind of key that
// is not an integer or a string), or a value in it that cannot be.
func anyKeysUnservable(items map[any]any) error {
	for key, item := range items {
		switch key.(type) {
		case string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		default:
			if unencodable(map[any]any{key: nil}) != nil {
				return errNonStringKey
			}
		}

		err := unservable(item)
		if err != nil {
			return err
		}
	}

	return nil
}

// finiteOrErr is the error of a NaN or an infinity, nil for any other number.
func finiteOrErr(number float64) error {
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return errNonFiniteNumber
	}

	return nil
}

// anyUnservable is the first reason that one of the items cannot be put in an answer.
func anyUnservable(items iter.Seq[any]) error {
	for item := range items {
		err := unservable(item)
		if err != nil {
			return err
		}
	}

	return nil
}

// IsValid is checking if the current flag is valid.
// Validating a flag also keeps the cached parses of its nikunjy queries until its rules
// are garbage collected, so validating the flags of a configuration load is what keeps
// their queries cached across reloads.
func (f *InternalFlag) IsValid(svc *Service) error {
	return f.IsValidContext(context.Background(), svc)
}

// IsValidContext is [InternalFlag.IsValid] for a caller that has a context: the warnings of the validation are logged
// with that context.
func (f *InternalFlag) IsValidContext(ctx context.Context, svc *Service) error {
	if len(f.GetVariations()) == 0 {
		return errNoVariationAvailable
	}

	err := validateVariationTypes(f.GetVariations())
	if err != nil {
		return err
	}

	err = f.checkFinite()
	if err != nil {
		return err
	}

	// Validate that we have a default Rule
	if f.GetDefaultRule() == nil {
		return errMissingDefaultRule
	}

	err = f.SpanAttributes.CheckWith(svc.spanRefusals)
	if err != nil {
		return fmt.Errorf("spanAttributes: %w", err)
	}

	err = f.checkStepsSpanAttributes()
	if err != nil {
		return err
	}

	const isDefaultRule = true
	// Validate rules
	err = f.GetDefaultRule().IsValid(svc, isDefaultRule, f.GetVariations())
	if err != nil {
		return wrapSegmentError(err, "defaultRule")
	}

	held, err := f.validateRules(ctx, svc)
	if err != nil {
		return err
	}

	err = f.validateScheduledSegments(svc)
	if err != nil {
		return err
	}

	err = f.validateScheduledRollouts()
	if err != nil {
		return err
	}

	f.resolveRules(svc, held)

	if f.Scheduled != nil {
		for i := range *f.Scheduled {
			(*f.Scheduled)[i].resolveRules(svc, nil)
		}
	}

	f.buildPercentagePlans()
	f.buildOutcomeMetadata()

	return nil
}

// GetVariations is the getter of the field Variations.
func (f *InternalFlag) GetVariations() map[string]*any {
	if f.Variations == nil {
		return map[string]*any{}
	}

	return *f.Variations
}

// GetRules returns the rules of the flag.
func (f *InternalFlag) GetRules() []Rule {
	if f.Rules == nil {
		return []Rule{}
	}

	return *f.Rules
}

// GetRuleIndexByName returns the index of the rule with the given name, or nil if there is none.
func (f *InternalFlag) GetRuleIndexByName(name string) *int {
	for index, rule := range f.GetRules() {
		if rule.GetName() == name {
			return &index
		}
	}

	return nil
}

// GetDefaultRule is the getter of the field DefaultRule.
func (f *InternalFlag) GetDefaultRule() *Rule {
	return f.DefaultRule
}

// Internal returns the flag itself.
func (f *InternalFlag) Internal() *InternalFlag { return f }

// IsTrackEvents is the getter of the field TrackEvents.
func (f *InternalFlag) IsTrackEvents() bool {
	if f.TrackEvents == nil {
		return true
	}

	return *f.TrackEvents
}

// IsDisable is the getter for the field Disable.
func (f *InternalFlag) IsDisable() bool {
	if f.Disable == nil {
		return false
	}

	return *f.Disable
}

// GetVersion is the getter for the field Version.
func (f *InternalFlag) GetVersion() string {
	if f.Version == nil {
		return ""
	}

	return *f.Version
}

// GetVariationValue return the value of variation from his name.
func (f *InternalFlag) GetVariationValue(name string) any {
	if v, exists := f.GetVariations()[name]; exists && v != nil {
		return *v
	}

	return nil
}

// GetBucketingKey return the name of the custom bucketing key if we are using one.
func (f *InternalFlag) GetBucketingKey() string {
	if f.BucketingKey == nil {
		return ""
	}

	return *f.BucketingKey
}

// RequiresBucketing checks if the flag requires a bucketing key for evaluation
// A flag requires bucketing if it has percentage-based rules or progressive rollouts,
// including those introduced by scheduled rollout steps.
func (f *InternalFlag) RequiresBucketing() bool {
	// Check if default rule requires bucketing and if any targeting rule requires bucketing
	if f.defaultRuleRequiresBucketing() || f.rulesRequireBucketing(f.GetRules()) {
		return true
	}

	// Check if any scheduled rollout steps introduce bucketing requirements
	if f.Scheduled != nil {
		for _, step := range *f.Scheduled {
			if step.defaultRuleRequiresBucketing() || step.rulesRequireBucketing(step.GetRules()) {
				return true
			}
		}
	}

	return false
}

// GetBucketingKeyValue return the value of the bucketing key from the context
// If requiresBucketing is false, it allows empty keys for flags that don't need them.
func (f *InternalFlag) GetBucketingKeyValue(ctx ffcontext.Context) (string, error) {
	// Check if custom bucketing key is provided
	if f.BucketingKey != nil {
		key := f.GetBucketingKey()
		if key == "" {
			return ctx.GetKey(), nil
		}

		value, err := evalcore.GetNestedFieldValue(ctx.GetCustom(), key)
		if err != nil {
			return "", fmt.Errorf("impossible to find bucketingKey in context: %w", err)
		}

		switch str := value.(type) {
		case string:
			if str == "" {
				return f.requiresBucketingCheck("bucketing")
			}

			return str, nil
		default:
			return "", errInvalidBucketingKey
		}
	}

	// Check if targeting key is required for this flag
	if ctx.GetKey() == "" {
		return f.requiresBucketingCheck("targeting")
	}

	return ctx.GetKey(), nil
}

// GetMetadata return the metadata associated to the flag.
func (f *InternalFlag) GetMetadata() map[string]any {
	if f.Metadata == nil {
		return nil
	}

	return *f.Metadata
}

// markEffective records on the answer the trackEvents setting and the version that a due scheduled step of f set, as
// they are in flag, the flag after the due steps were applied (f when none is). A caller then does not read them from
// the unscheduled flag. A setting that no due step carries is left out: the flag has it already, and the answer stays
// as small as before.
func (f *InternalFlag) markEffective(flag *InternalFlag, evaluationDate time.Time, details *ResolutionDetails) {
	if flag == f || f.Scheduled == nil {
		return
	}

	for i := range *f.Scheduled {
		step := &(*f.Scheduled)[i]
		if !isStepDue(step, evaluationDate) {
			continue
		}

		if step.TrackEvents != nil && !details.TrackEventsSet {
			details.TrackEvents = flag.IsTrackEvents()
			details.TrackEventsSet = true
		}

		if step.Version != nil && !details.VersionSet {
			details.Version = flag.GetVersion()
			details.VersionSet = true
		}
	}
}

func (f *InternalFlag) isCacheable() bool {
	isDynamic := (f.Scheduled != nil && len(*f.Scheduled) > 0) || f.Experimentation != nil

	return !isDynamic
}

// selectVariation is doing the magic to select the variation that should be used for this specific user
// to always affect the user to the same segment we are using a hash of the flag name + key.
func (f *InternalFlag) selectVariation(
	svc *Service, flagName, key string, ctx ffcontext.Context, flagCtx *Context,
) (variationSelection, error) {
	rules := f.GetRules()
	hasRule := len(rules) != 0
	// Shared by all the rules below: the context is converted to a map at most once.
	queryCtx := &queryContext{
		svc: svc, ctx: ctx, segments: flagCtx.Segments, requestContext: flagCtx.RequestContext,
		catalog: catalogOf(svc, flagCtx), prepared: preparedOf(ctx),
	}
	// Check all targeting in order, the first to match will be the one used.
	if hasRule {
		for ruleIndex := range rules {
			target := &rules[ruleIndex]

			variationName, err := target.evaluateWith(key, queryCtx, flagName, false)
			if err != nil {
				// the targeting does not apply
				if errors.Is(err, errRuleNotApply) {
					continue
				}

				return variationSelection{}, err
			}

			reason := selectEvaluationReason(hasRule, true, target.IsDynamic(), false)

			return variationSelection{
				name:          variationName,
				reason:        reason,
				ruleIndex:     f.ruleIndexPtr(ruleIndex),
				ruleName:      target.Name,
				segmentStatus: queryCtx.segmentStatus,
				cacheable: f.isCacheable() && target.ProgressiveRollout == nil &&
					queryCtx.segmentStatus == segment.StatusNone,
			}, err
		}
	}

	if f.DefaultRule == nil {
		return variationSelection{}, errNoDefaultTargetingFor
	}

	variationName, err := f.GetDefaultRule().evaluateWith(key, queryCtx, flagName, true)
	if err != nil {
		return variationSelection{}, err
	}

	reason := selectEvaluationReason(hasRule, false, f.GetDefaultRule().IsDynamic(), true)

	return variationSelection{
		name:          variationName,
		reason:        reason,
		segmentStatus: queryCtx.segmentStatus,
		cacheable: f.isCacheable() && f.GetDefaultRule().ProgressiveRollout == nil &&
			queryCtx.segmentStatus == segment.StatusNone,
	}, nil
}

// servesOwnedCopy says that the value of an evaluation of f on flag (what applyScheduledRolloutSteps returned) must be
// copied for the caller: f has scheduled steps, so its callers take the value as already copied, whether flag is the
// flag of the steps that are due or f itself.
func (f *InternalFlag) servesOwnedCopy(flag *InternalFlag) bool {
	return flag != f || f.Scheduled != nil
}

// applyScheduledRolloutSteps is checking if the flag has a scheduled rollout configured.
// If yes we merge the changes to the current flag.
//
// The flag that results only depends on how many steps are due, so it is built once for each
// count (see scheduledMemo) and shared, read-only, by the evaluations. The flag f is never modified.
func (f *InternalFlag) applyScheduledRolloutSteps(svc *Service, evaluationDate time.Time) (*InternalFlag, error) {
	if f.Scheduled == nil {
		return f, nil
	}

	// We only keep the steps that are already active (date in the past or now).
	due := 0

	for i := range *f.Scheduled {
		if isStepDue(&(*f.Scheduled)[i], evaluationDate) {
			due++
		}
	}

	if due == 0 {
		// no step is due: the flag is served as it is, as a flag with no steps is. The callers only read the result
		// (it is shared by the evaluations, see above), so the flag is not copied and memoized for the count of 0.
		return f, nil
	}

	flag, err := svc.scheduled.Get(f.Scheduled, due, func() (*InternalFlag, error) {
		built := f.buildScheduledFlag(evaluationDate)

		// the rules that a step added or changed are resolved once, with the flag that is shared
		built.resolveRules(svc, nil)
		built.buildPercentagePlans()
		built.buildOutcomeMetadata()

		return built, nil
	})
	if err != nil {
		return nil, fmt.Errorf("build the flag with its due steps: %w", err)
	}

	return flag, nil
}

func isStepDue(step *ScheduledStep, evaluationDate time.Time) bool {
	return step.Date != nil && (step.Date.Before(evaluationDate) || step.Date.Equal(evaluationDate))
}

// buildScheduledFlag applies the due steps on a deep copy of the flag.
func (f *InternalFlag) buildScheduledFlag(evaluationDate time.Time) *InternalFlag {
	dueSteps := make([]ScheduledStep, 0, len(*f.Scheduled))
	for _, step := range *f.Scheduled {
		if isStepDue(&step, evaluationDate) {
			dueSteps = append(dueSteps, step)
		}
	}

	flagCopy := f.DeepCopy()

	// We apply the steps in chronological order (oldest first) so that, when
	// several steps edit the same rule/field, the most recent step always wins
	// regardless of the order they are declared in the configuration.
	// The sort is stable so that steps sharing the exact same date keep their
	// declaration order (the last one declared is applied last, and wins).
	slices.SortStableFunc(dueSteps, func(a, b ScheduledStep) int {
		if a.Date.Before(b.Date.Time) {
			return -1
		}

		if b.Date.Before(a.Date.Time) {
			return 1
		}

		return 0
	})

	// We apply the scheduled rollout
	for _, steps := range dueSteps {
		flagCopy.applyScheduledStep(&steps)
	}

	return flagCopy
}

// checkStepsSpanAttributes refuses a scheduled step that sets span attributes: a step cannot change them, so the key
// would do nothing.
func (f *InternalFlag) checkStepsSpanAttributes() error {
	if f.Scheduled == nil {
		return nil
	}

	for i := range *f.Scheduled {
		if (*f.Scheduled)[i].SpanAttributes != nil {
			return fmt.Errorf("%w: scheduledRollout[%d]", errStepSpanAttributes, i)
		}
	}

	return nil
}

// applyScheduledStep merges the fields that steps sets into the flag.
func (f *InternalFlag) applyScheduledStep(steps *ScheduledStep) {
	f.Rules = MergeSetOfRules(f.GetRules(), steps.GetRules())
	if steps.Disable != nil {
		f.Disable = steps.Disable
	}

	if steps.TrackEvents != nil {
		f.TrackEvents = steps.TrackEvents
	}

	if steps.DefaultRule != nil {
		f.DefaultRule.MergeRules(*steps.DefaultRule)
	}

	if steps.Variations != nil {
		maps.Copy(f.GetVariations(), steps.GetVariations())
	}

	if steps.Version != nil {
		f.Version = steps.Version
	}

	if steps.Experimentation != nil {
		if f.Experimentation == nil {
			f.Experimentation = &ExperimentationRollout{}
		}

		if steps.Experimentation.Start != nil {
			f.Experimentation.Start = steps.Experimentation.Start
		}

		if steps.Experimentation.End != nil {
			f.Experimentation.End = steps.Experimentation.End
		}
	}
}

// isExperimentationOver checks if we are in an experimentation or not.
func (f *InternalFlag) isExperimentationOver(evaluationDate time.Time) bool {
	return f.Experimentation != nil &&
		((f.Experimentation.Start != nil && evaluationDate.Before(f.Experimentation.Start.Time)) ||
			(f.Experimentation.End != nil && evaluationDate.After(f.Experimentation.End.Time)))
}

// validateRules validates the rules (not the default one) and returns the resolved query of their nikunjy queries,
// which the caller holds until the rules point to them.
func (f *InternalFlag) validateRules(ctx context.Context, svc *Service) ([]*ResolvedQuery, error) {
	const isDefaultRule = false

	ruleNames := map[string]any{}
	rules := f.GetRules()

	held := make([]*ResolvedQuery, len(rules))
	for i := range rules {
		rule := &rules[i]

		var err error

		// held[i] stays nil when the rule has no nikunjy query
		var kept heldQuery

		kept, err = rule.validate(svc, isDefaultRule, f.GetVariations())
		if err != nil {
			return nil, wrapSegmentError(err, ruleLabel(i, rule))
		}

		held[i] = kept.query

		svc.warnUndefinedSegments(ctx, rule, i, evaluatorOfResolved(held[i]))

		// Check if we have duplicated rule name
		if _, ok := ruleNames[rule.GetName()]; ok && rule.GetName() != "" {
			return nil, fmt.Errorf("%w: %s", errDuplicatedRuleName, rule.GetName())
		} else if rule.GetName() != "" {
			ruleNames[rule.GetName()] = nil
		}
	}

	return held, nil
}

// rulesRequireBucketing checks if any of the rules require bucketing.
func (*InternalFlag) rulesRequireBucketing(rules []Rule) bool {
	for i := range rules {
		if rules[i].RequiresBucketing() {
			return true
		}
	}

	return false
}

// defaultRuleRequiresBucketing checks if the default rule requires bucketing.
func (f *InternalFlag) defaultRuleRequiresBucketing() bool {
	return f.DefaultRule != nil && f.DefaultRule.RequiresBucketing()
}

// requiresBucketingCheck is called for an empty key only: it checks if the flag needs one and returns the
// appropriate error. The rules are scanned here, not for every evaluation.
func (f *InternalFlag) requiresBucketingCheck(key string) (string, error) {
	if f.RequiresBucketing() {
		return "", &internalerror.EmptyBucketingKeyError{Message: fmt.Sprintf("Empty %s key", key)}
	}

	return "", nil
}

// detachedMetadata returns a copy of the metadata of the flag: the flag is the cached one (or a memoized flag
// built from it), both are shared by concurrent evaluations, and the caller owns what it receives.
func (f *InternalFlag) detachedMetadata() map[string]any {
	return CloneMetadata(f.GetMetadata())
}

// CloneValue returns a deep copy of the objects and arrays of a variation value, the other values (immutable)
// are returned as they are. The value a flag returns is the one stored in the cache, shared by every evaluation.
func CloneValue(val any) any {
	return cloneVariationValue(val)
}

// failedAnswer is the answer of the flag when the evaluation failed with the error: the default value, the error
// reason and the base metadata of the flag.
func (f *InternalFlag) failedAnswer(code ErrorCode, err error) ResolutionDetails {
	metadata, shared := f.baseMetadata()

	return ResolutionDetails{
		Variant:        VariationSDKDefault,
		Reason:         ReasonError,
		ErrorCode:      code,
		ErrorMessage:   err.Error(),
		Metadata:       metadata,
		MetadataShared: shared,
	}
}

// CloneSharedMetadata returns a copy of the metadata that a flag shares with its answers (see
// [ResolutionDetails.MetadataShared]): one allocation, no walk of the entries, since a shared map holds no container.
func CloneSharedMetadata(metadata map[string]any) map[string]any {
	return maps.Clone(metadata)
}

// CloneMetadata returns a deep copy of the metadata of a flag, nil for nil. The metadata a flag holds is the
// one of the cache, shared by every evaluation: a caller that wants to hand it out or to change it works on a copy.
func CloneMetadata(metadata map[string]any) map[string]any {
	if metadata == nil {
		return nil
	}

	// one allocation for the usual metadata (strings, numbers, booleans): only the containers are copied again.
	cloned := maps.Clone(metadata)
	for key, val := range cloned {
		switch val.(type) {
		case map[string]any, map[any]any, []any:
			cloned[key] = cloneVariationValue(val)
		}
	}

	return cloned
}

// cloneVariationValue deep copies the JSON-like values (objects and arrays) of a variation, the
// other values are immutable.
func cloneVariationValue(val any) any {
	switch typed := val.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, e := range typed {
			out[k] = cloneVariationValue(e)
		}

		return out
	case map[any]any:
		out := make(map[any]any, len(typed))
		for k, e := range typed {
			out[k] = cloneVariationValue(e)
		}

		return out
	case []any:
		out := make([]any, len(typed))
		for i, e := range typed {
			out[i] = cloneVariationValue(e)
		}

		return out
	default:
		return val
	}
}

// checkFinite refuses a value that JSON cannot carry (a NaN, an infinity, a map key that is not a string) in the
// metadata of the flag and in every scheduled step: the variations and the metadata a step changes, and the
// percentages of its rules. A step is read as late as the flag is answered, so a number in it would only fail then.
func (f *InternalFlag) checkFinite() error {
	if f.Metadata != nil {
		for _, item := range *f.Metadata {
			err := unservable(item)
			if err != nil {
				return fmt.Errorf("metadata: %w", err)
			}
		}
	}

	// a disabled rule is skipped by the rule validation, and still reaches the answers
	err := rulesFinite(f.GetRules(), f.DefaultRule)
	if err != nil {
		return err
	}

	if f.Scheduled == nil {
		return nil
	}

	for i := range *f.Scheduled {
		stepErr := stepFinite(&(*f.Scheduled)[i])
		if stepErr != nil {
			return fmt.Errorf("scheduled step %d: %w", i, stepErr)
		}
	}

	return nil
}

// stepFinite refuses a NaN or an infinity in the metadata, the variations or the rule percentages of the step.
func stepFinite(step *ScheduledStep) error {
	if step.Metadata != nil {
		for _, item := range *step.Metadata {
			err := unservable(item)
			if err != nil {
				return fmt.Errorf("metadata: %w", err)
			}
		}
	}

	for name, value := range step.GetVariations() {
		if value == nil {
			continue
		}

		err := unservable(*value)
		if err != nil {
			return fmt.Errorf("variation %s: %w", name, err)
		}
	}

	return rulesFinite(step.GetRules(), step.DefaultRule)
}

// rulesFinite refuses a percentage of a rule or of the default rule that is NaN or infinite, in the rule or in its
// progressive rollout.
func rulesFinite(rules []Rule, defaultRule *Rule) error {
	for i := range rules {
		err := ruleFinite(&rules[i])
		if err != nil {
			return err
		}
	}

	if defaultRule == nil {
		return nil
	}

	return ruleFinite(defaultRule)
}

// ruleFinite is rulesFinite for one rule.
func ruleFinite(rule *Rule) error {
	for _, percentage := range rule.GetPercentages() {
		err := unservable(percentage)
		if err != nil {
			return fmt.Errorf("a percentage: %w", err)
		}
	}

	if rule.ProgressiveRollout == nil {
		return nil
	}

	for _, end := range []*ProgressiveRolloutStep{rule.ProgressiveRollout.Initial, rule.ProgressiveRollout.End} {
		if end == nil || end.Percentage == nil {
			continue
		}

		err := unservable(*end.Percentage)
		if err != nil {
			return fmt.Errorf("a progressive rollout percentage: %w", err)
		}
	}

	return nil
}
