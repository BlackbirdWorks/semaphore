package flagdef

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/diegoholiveira/jsonlogic/v3"
)

const (
	wrapNotExistFormat = "%w %s does not exist"
)

// maxProgressivePercentage is the largest percentage that a progressive rollout starts from. An end percentage above
// it reads as it, as GO Feature Flag does.
const maxProgressivePercentage = 100

var (
	errRolloutInitialNotLowerThanEnd = errors.New(
		"invalid progressive rollout, initial percentage should be lower than end percentage",
	)
	errImpossibleToReturnValue          = errors.New("impossible to return value")
	errInvalidPercentagesShouldNot      = errors.New("invalid percentages: should not be empty")
	errInvalidPercentageVariation       = errors.New("invalid percentage: variation")
	errInvalidPercentagesShouldNotBe    = errors.New("invalid percentages: should not be equal to 0")
	errInvalidPercentagesTheSum         = errors.New("invalid percentages: the sum")
	errInvalidPercentage                = errors.New("invalid percentage")
	errInvalidProgressiveRolloutInitial = errors.New(
		"invalid progressive rollout, initial and end steps are required",
	)
	errInvalidProgressiveRolloutEnd              = errors.New("invalid progressive rollout, end variation")
	errInvalidProgressiveRolloutInitialVariation = errors.New("invalid progressive rollout, initial variation")
	errInvalidVariation                          = errors.New("invalid variation")
	errEachTargetingShouldHave                   = errors.New("each targeting should have a query")
	errInvalidJsonlogicQuery                     = errors.New("invalid jsonlogic query")
	errInvalidOnError                            = errors.New("invalid onError: want skip or match")
	errSegmentInDefaultRule                      = fmt.Errorf(
		"%w: segment terms are not allowed in the defaultRule",
		ErrInvalidSegment,
	)
)

// heldQuery is the resolved query that a validation keeps alive: it is empty (nil query) for a rule without a nikunjy
// query.
type heldQuery struct{ query *ResolvedQuery }

// IsValid is checking if the rule is valid.
func (r *Rule) IsValid(svc *Service, defaultRule bool, variations map[string]*any) error {
	_, err := r.validate(svc, defaultRule, variations)

	return err
}

// validate is IsValid. It also returns the resolved query of a nikunjy query, with the evaluator that validated it, so
// that the caller does not look the query up again and keeps it alive until a rule points to it. The held query is
// empty if the rule has no nikunjy query to validate.
func (r *Rule) validate(
	svc *Service, defaultRule bool, variations map[string]*any,
) (heldQuery, error) {
	if !defaultRule && r.IsDisable() {
		return heldQuery{}, nil
	}

	if r.Percentages == nil && r.ProgressiveRollout == nil && r.VariationResult == nil {
		return heldQuery{}, errImpossibleToReturnValue
	}

	held, err := r.validateQuery(svc, defaultRule)
	if err != nil {
		return heldQuery{}, err
	}

	err = r.validateOnError()
	if err != nil {
		return heldQuery{}, err
	}

	err = r.validatePercentages(variations)
	if err != nil {
		return heldQuery{}, err
	}

	err = r.validateProgressiveRollout(variations)
	if err != nil {
		return heldQuery{}, err
	}

	err = r.validateVariationResult(variations)
	if err != nil {
		return heldQuery{}, err
	}

	return held, nil
}

// validatePercentages validates the percentage configuration of the rule.
// It checks that percentages are not empty, none of them is negative or not a finite number,
// the sum is not zero and does not overflow once scaled, and all referenced variations exist in the provided
// variations map.
func (r *Rule) validatePercentages(variations map[string]*any) error {
	if r.Percentages == nil {
		return nil
	}

	percentages := r.GetPercentages()
	if len(percentages) == 0 {
		return errInvalidPercentagesShouldNot
	}

	count := float64(0)

	for variationKey, pct := range percentages {
		err := r.validateSinglePercentage(pct, "variation "+variationKey)
		if err != nil {
			return err
		}

		count += pct

		if _, ok := variations[variationKey]; !ok {
			return fmt.Errorf(wrapNotExistFormat, errInvalidPercentageVariation, variationKey)
		}
	}

	if count == 0 {
		return errInvalidPercentagesShouldNotBe
	}

	// the buckets are scaled by PercentageMultiplier and stored as uint32.
	if count*PercentageMultiplier > math.MaxUint32 {
		return fmt.Errorf("%w (%v) is too large", errInvalidPercentagesTheSum, count)
	}

	return nil
}

// validateSinglePercentage validates a single percentage.
func (*Rule) validateSinglePercentage(p float64, errCtx string) error {
	if p < 0 || math.IsNaN(p) || math.IsInf(p, 0) {
		return fmt.Errorf("%w: %s has a negative or non-finite percentage (%v)", errInvalidPercentage, errCtx, p)
	}

	return nil
}

// validateProgressiveRollout validates the progressive rollout configuration of the rule.
// It checks that the initial percentage is lower than the end percentage, and that
// both the initial and end variations exist in the provided variations map.
func (r *Rule) validateProgressiveRollout(variations map[string]*any) error {
	if r.ProgressiveRollout == nil {
		return nil
	}

	progRollout := r.GetProgressiveRollout()
	if progRollout.Initial == nil || progRollout.End == nil {
		return errInvalidProgressiveRolloutInitial
	}

	initialPct := progRollout.Initial.getPercentage()

	err := r.validateSinglePercentage(initialPct, "initial step percentage")
	if err != nil {
		return err
	}

	if initialPct > maxProgressivePercentage {
		return fmt.Errorf("%w: initial step percentage is above %v (%v)", errInvalidPercentage,
			maxProgressivePercentage, initialPct)
	}

	endPct := progRollout.End.getPercentage()

	err = r.validateSinglePercentage(endPct, "end step percentage")
	if err != nil {
		return err
	}

	if endPct < initialPct {
		return fmt.Errorf("%w: %v/%v", errRolloutInitialNotLowerThanEnd, initialPct, endPct)
	}

	endVar := progRollout.End.getVariation()
	if _, ok := variations[endVar]; !ok {
		return fmt.Errorf(wrapNotExistFormat, errInvalidProgressiveRolloutEnd,
			endVar,
		)
	}

	initialVar := progRollout.Initial.getVariation()
	if _, ok := variations[initialVar]; !ok {
		return fmt.Errorf(wrapNotExistFormat, errInvalidProgressiveRolloutInitialVariation,
			initialVar,
		)
	}

	return nil
}

// validateVariationResult validates the simple variation result configuration of the rule.
// It checks that the variation result exists in the provided variations map.
// This validation only applies when the rule uses a simple variation result
// (not percentages or progressive rollout).
func (r *Rule) validateVariationResult(variations map[string]*any) error {
	if r.Percentages != nil || r.ProgressiveRollout != nil || r.VariationResult == nil {
		return nil
	}

	if _, ok := variations[r.GetVariationResult()]; !ok {
		return fmt.Errorf("%w: %s does not exist", errInvalidVariation, r.GetVariationResult())
	}

	return nil
}

// validateQuery validates the query configuration of the rule: that the query is not empty and that its format is
// valid, JSONLogic or Nikunjy. It also returns the resolved query of a nikunjy query; the held query is empty for the
// query of a default rule and for a JSONLogic query.
func (r *Rule) validateQuery(svc *Service, defaultRule bool) (heldQuery, error) {
	if defaultRule {
		if r.Query != nil && hasSegmentTerm(r.GetQuery()) {
			return heldQuery{}, errSegmentInDefaultRule
		}

		return heldQuery{}, nil
	}

	if r.Query == nil {
		return heldQuery{}, errEachTargetingShouldHave
	}

	// Validate the query with the parser
	switch r.GetQueryFormat() {
	case JSONLogicQueryFormat:
		// the JsonLogic library does not know inSegment: the compilation of the decoded query validates it
		compiled, segErr := compileQuery(r.GetQuery())
		if segErr != nil || compiled.jlSeg != nil {
			return heldQuery{}, segErr
		}

		if !jsonlogic.IsValid(strings.NewReader(r.GetQuery())) {
			return heldQuery{}, errInvalidJsonlogicQuery
		}

		return heldQuery{}, nil
	default:
		resolved, err := svc.validateNikunjy(r.GetQuery())
		if err != nil {
			return heldQuery{}, err
		}

		return heldQuery{query: resolved}, nil
	}
}
