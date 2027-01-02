package flagdef

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"time"

	"github.com/diegoholiveira/jsonlogic/v3"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/internalerror"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	errorLiteral = "error"
	queryName    = "query"
)

const (
	// maxPercentage is the percentage that selects every user.
	maxPercentage = 100
)

const (
	// NikunjyQueryFormat is the query format of the Nikunjy query language.
	NikunjyQueryFormat QueryFormat = "nikunjy"
	// JSONLogicQueryFormat is the query format of JSON Logic queries.
	JSONLogicQueryFormat QueryFormat = "jsonlogic"
)

var (
	errEvaluateRuleNoKey           = errors.New("evaluate Rule: no key for bucketing-required rule")
	errEvaluateRuleNoEvaluation    = errors.New("evaluate Rule: no evaluation context")
	errProgressiveRolloutRequiresA = errors.New("progressive rollout requires a bucketing key")
	errPercentageRolloutRequiresA  = errors.New("percentage rollout requires a bucketing key")
	errErrorInTheConfiguration     = errors.New("error in the configuration, no variation available for this rule")
	errErrorInTheProgressive       = errors.New("error in the progressive rollout, missing params")
	errImpossibleToFindThe         = errors.New("impossible to find the variation")
)

// errRuleNotApply is returned by evaluate when the rule does not apply to the context.
// It is a sentinel to avoid allocating a RuleNotApplyError for every non-matching rule.
var errRuleNotApply = errors.New("rule does not apply")

// QueryFormat is the query language of the rules.
type QueryFormat = string

// Rule represents a rule applied by the flag.
type Rule struct {
	// Name is the name of the rule, this field is mandatory if you want
	// to update the rule during scheduled rollout
	Name *string `json:"name,omitzero" jsonschema:"title=name,description=Name is the name of the rule. This field is mandatory if you want to update the rule during scheduled rollout." toml:"name,omitempty" yaml:"name,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Query represents the query used to target the audience of the flag.
	Query *string `json:"query,omitzero" jsonschema:"title=query,description=The query that allow to check in the evaluation context match. Note: in the defaultRule field query is ignored." toml:"query,omitempty" yaml:"query,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// VariationResult represents the variation name to use if the rule apply for the user.
	// In case we have a percentage field in the config VariationResult is ignored
	VariationResult *string `json:"variation,omitzero" jsonschema:"title=variation,description=The variation name to use if the rule apply for the user. In case we have a percentage field in the config this field is ignored" toml:"variation,omitempty" yaml:"variation,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Percentages represents the percentage we should give to each variation.
	// example: variationA = 10%, variationB = 80%, variationC = 10%
	Percentages *map[string]float64 `json:"percentage,omitzero" jsonschema:"title=percentage,description=Represents the percentage we should give to each variation." toml:"percentage,omitempty" yaml:"percentage,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// ProgressiveRollout is your struct to configure a progressive rollout deployment of your flag.
	// It will allow you to ramp up the percentage of your flag over time.
	// You can decide at which percentage you starts with and at what percentage you ends with in your release ramp.
	// Before the start date we will serve the initial percentage and, after we will serve the end percentage.
	ProgressiveRollout *ProgressiveRollout `json:"progressiveRollout,omitzero" jsonschema:"title=progressiveRollout,description=Configure a progressive rollout deployment of your flag." toml:"progressiveRollout,omitempty" yaml:"progressiveRollout,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Disable indicates that this rule is disabled.
	Disable *bool `json:"disable,omitempty" jsonschema:"title=disable,description=Indicates that this rule is disabled." toml:"disable,omitempty" yaml:"disable,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// OnError says what the rule does when its result depends on a segment() term whose membership is unknown
	// (the store is down, ...): "skip" (the default) does not match the rule, "match" matches it, for the rules that
	// deny. It has no effect on a rule without segment() terms.
	OnError *string `json:"onError,omitzero" jsonschema:"title=onError,description=What the rule does when its result depends on a segment() term whose membership is unknown: skip (default) or match. It has no effect on a rule without segment() terms.,enum=skip,enum=match" toml:"onError,omitempty" yaml:"onError,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Resolved is the evaluator and the compiled form of Query that the validation of the flag keeps, so that
	// evaluating the rule looks nothing up by the text of the query. Derived data, see [ResolvedQuery].
	Resolved *ResolvedQuery `json:"-" jsonschema:"-" toml:"-" yaml:"-"`

	// plan is the percentage rollout computed once from Percentages (see percentagePlan). Derived data: it is built
	// before the flag is published, never written afterwards, and ignored by SameDefinition.
	plan *percentagePlan
}

// queryContext is the evaluation context as targeting queries read it. The map is built on
// first use and shared by every rule of a flag, so a flag with several targeting rules
// converts the context once per evaluation instead of once per rule. Because it is shared,
// the query engines must only read the map, never modify it. The JSON form JsonLogic reads
// is shared the same way.
type queryContext struct {
	ctx                 ffcontext.Context
	parsedEvalCtxAsData any
	// segments answers the membership lookups of the segment() terms.
	segments segment.Provider
	// catalog is the catalog of the evaluation: the one of the Context, else the one of the Service.
	catalog *segment.Catalog
	// requestContext is the context of the calls of segments, see Context.RequestContext.
	requestContext context.Context //nolint:containedctx // lives for one evaluation, like the Context it is copied from
	// ruleName is the name of the rule being evaluated, nil when it has none; flagName is the key of its flag. Both only
	// name the failing query in a log line.
	ruleName *string
	flagName string
	// svc owns the caches that evaluating the queries uses.
	svc *Service
	// prepared is the context of the request when the caller prepared one for all its flags: its map is the one of
	// parsedEvalCtxAsMap, shared and read only.
	prepared           *PreparedContext
	parsedEvalCtxAsMap map[string]any
	// attrs is what the nikunjy queries and the segment lookups read: the attributes of ctx where they are.
	attrs parser.Source
	// typed holds the decoded JSON form of the typed objects of the context that the evaluation read, see
	// typedAttribute.
	typed                map[string]typedObject
	parsedEvalCtxAsBytes []byte
	// segmentStatus is the health of the segment lookups of the evaluation.
	segmentStatus segment.Status
}

// errorClassAttr is the type of an error for a log line, never its text: the text of an evaluation error can hold
// values of the evaluation context.
func errorClassAttr(err error) slog.Attr {
	return slog.String(errorLiteral, valueType(err))
}

// valueType is the type name of a value, for a log line that must not carry the value.
func valueType(value any) string { return fmt.Sprintf("%T", value) }

// RequiresBucketing checks if this rule requires a bucketing key for evaluation.
func (r *Rule) RequiresBucketing() bool {
	// Rules with percentages need bucketing for distribution
	if r.Percentages != nil && len(r.GetPercentages()) > 0 {
		return true
	}

	// Rules with progressive rollout need bucketing
	if r.ProgressiveRollout != nil {
		return true
	}

	return false
}

// Evaluate is checking if the rule applies to for the user.
// If yes, it returns the variation you should use for this rule. The queries are parsed and cached
// by svc, which is required.
func (r *Rule) Evaluate(svc *Service, key string, ctx ffcontext.Context, flagName string, isDefault bool,
) (string, error) {
	if svc == nil {
		return "", errNoService
	}

	v, err := r.evaluateWith(key, &queryContext{svc: svc, ctx: ctx, catalog: svc.segments}, flagName, isDefault)
	if errors.Is(err, errRuleNotApply) {
		return "", &internalerror.RuleNotApplyError{Context: ctx}
	}

	return v, err
}

// queryAttr says which query failed, without its text (the text is flag content): the flag key, the name of the rule
// when it has one, and the size of the query. A flag key and a rule name are configuration, not user data.
func (q *queryContext) queryAttr(query string) slog.Attr {
	attrs := []any{slog.String("flag", q.flagName)}

	if q.ruleName != nil {
		attrs = append(attrs, slog.String("rule", *q.ruleName))
	}

	return slog.Group(queryName, append(attrs, slog.Int("bytes", len(query)))...)
}

func (q *queryContext) mapOnce() map[string]any {
	if q.parsedEvalCtxAsMap == nil {
		if q.prepared != nil {
			q.parsedEvalCtxAsMap = q.prepared.attributes()

			return q.parsedEvalCtxAsMap
		}

		if q.attrs.Reserved {
			// from the parts that the queries read, so the context is read once whatever the formats of the queries
			q.parsedEvalCtxAsMap = evalcore.AttributeMap(q.attrs.Attrs, q.attrs.Key, q.attrs.Anonymous)

			return q.parsedEvalCtxAsMap
		}

		q.parsedEvalCtxAsMap = evalcore.ContextToMap(q.ctx)
	}

	return q.parsedEvalCtxAsMap
}

// attrsRead says that attrs was set by source: it is reserved, or it holds a map (the context may have no attributes).
func (q *queryContext) attrsRead() bool {
	return q.attrs.Reserved || q.attrs.Attrs != nil
}

// source returns the attributes of the context for the queries, read in place on first use: the custom attributes of
// the context, with the names that [evalcore.ContextToMap] sets on top of them. Nothing is copied. The attributes are
// read only, as the map was, so every rule of the flag, and every flag of a prepared request, may read them.
func (q *queryContext) source() *parser.Source {
	if q.attrsRead() {
		return &q.attrs
	}

	switch {
	case q.prepared != nil:
		// the map of the request is shared by its flags
		q.attrs = q.prepared.querySource()
	case q.parsedEvalCtxAsMap != nil:
		// the map is built already: read it, the context is not read again
		q.attrs = parser.MapSource(q.parsedEvalCtxAsMap)
	default:
		q.attrs = parser.Source{
			Attrs: q.ctx.GetCustom(), Key: q.ctx.GetKey(), Anonymous: q.ctx.IsAnonymous(), Reserved: true,
		}
	}

	return &q.attrs
}

func (q *queryContext) jsonOnce() ([]byte, error) {
	if q.parsedEvalCtxAsBytes == nil {
		// encoding/json/v2 returns the bytes written before a failure: they are kept only when the encoding is whole
		encoded, err := jsonkit.Marshal(q.mapOnce())
		if err != nil {
			return nil, fmt.Errorf("encoding the evaluation context: %w", err)
		}

		q.parsedEvalCtxAsBytes = encoded
	}

	return q.parsedEvalCtxAsBytes, nil
}

// jsonData is the context in its JSON form when it has only JSON-like values: shared with the flags of a prepared
// request, built in one pass from the parts of the context when it is not prepared.
func (q *queryContext) jsonData() (any, bool) {
	if q.prepared != nil {
		return q.prepared.jsonData()
	}

	// the parts that the queries read are the ones that are converted, so the context is read once
	src := q.source()
	if !src.Reserved {
		return asJSONData(src.Attrs, 0)
	}

	return asJSONAttributes(src.Attrs, src.Key, src.Anonymous)
}

// dataOnce is the context decoded from its JSON form, which is the only shape JsonLogic accepts.
func (q *queryContext) dataOnce() (any, error) {
	if q.parsedEvalCtxAsData == nil {
		// Common case: the context only has JSON-like values, so what the encoding would
		// produce is built directly (the result is the same, without marshalling and parsing).
		if data, ok := q.jsonData(); ok {
			q.parsedEvalCtxAsData = data

			return data, nil
		}

		raw, err := q.jsonOnce()
		if err != nil {
			return nil, err
		}

		var data any

		unmarshalErr := jsonkit.Unmarshal(raw, &data)
		if unmarshalErr != nil {
			return nil, fmt.Errorf("decoding the evaluation context: %w", unmarshalErr)
		}

		q.parsedEvalCtxAsData = data
	}

	return q.parsedEvalCtxAsData, nil
}

// evaluateNikunjy is evaluateRule for the nikunjy query that eval evaluates.
//
//nolint:nonamedreturns // recover sets the result
func evaluateNikunjy(eval *parser.Evaluator, query string, queryCtx *queryContext) (success bool) {
	// Catch any panics that may occur during evaluation
	defer func() {
		if r := recover(); r != nil {
			if attrs, admitted := queryCtx.failureAttrs(query, slog.String("panic", valueType(r))); admitted {
				queryCtx.svc.logger.ErrorContext(
					queryCtx.logContext(),
					"panic recovered while evaluating query",
					attrs...)
			}

			success = false
		}
	}()

	return processNikunjy(queryCtx, eval, query)
}

func processNikunjy(queryCtx *queryContext, ev *parser.Evaluator, query string) bool {
	ok, err := ev.ProcessSource(queryCtx.source())
	if err != nil {
		if attrs, admitted := queryCtx.failureAttrs(query, errorClassAttr(err)); admitted {
			queryCtx.svc.logger.ErrorContext(
				queryCtx.logContext(),
				"error while evaluating the nikunjy query",
				attrs...)
		}

		return false
	}

	return ok
}

//nolint:nonamedreturns // recover sets the result
func evaluateRule(compiled *ResolvedQuery, queryCtx *queryContext) (success bool) {
	query := compiled.trimmed
	if query == "" {
		return true
	}

	// Catch any panics that may occur during evaluation
	defer func() {
		if r := recover(); r != nil {
			if attrs, admitted := queryCtx.failureAttrs(query, slog.String("panic", valueType(r))); admitted {
				queryCtx.svc.logger.ErrorContext(
					queryCtx.logContext(),
					"panic recovered while evaluating query",
					attrs...)
			}

			success = false
		}
	}()

	// the map of the context is shared by every rule of the flag: a query engine must not modify it.
	switch compiled.format {
	case JSONLogicQueryFormat:
		return evaluateJSONLogicQuery(compiled, queryCtx, query)
	default:
		evaluator, err := queryCtx.svc.evaluatorOf(compiled)
		if err != nil {
			if attrs, admitted := queryCtx.failureAttrs(query, errorClassAttr(err)); admitted {
				queryCtx.svc.logger.ErrorContext(
					queryCtx.logContext(),
					"error while parsing the nikunjy query",
					attrs...)
			}

			return false
		}

		return processNikunjy(queryCtx, evaluator, query)
	}
}

// evaluateJSONLogicQuery applies a JsonLogic query to the context; a failure is logged within the budget of the
// Service and the rule is false.
func evaluateJSONLogicQuery(compiled *ResolvedQuery, queryCtx *queryContext, query string) bool {
	data, err := queryCtx.dataOnce()
	if err != nil {
		if attrs, admitted := queryCtx.failureAttrs(query, errorClassAttr(err)); admitted {
			queryCtx.svc.logger.ErrorContext(
				queryCtx.logContext(),
				"error while marshalling the context for the jsonlogic query",
				attrs...)
		}

		return false
	}

	result, err := jsonlogic.ApplyInterface(compiled.jsonLogic, data)
	if err != nil {
		if attrs, admitted := queryCtx.failureAttrs(query, errorClassAttr(err)); admitted {
			queryCtx.svc.logger.ErrorContext(
				queryCtx.logContext(),
				"error while evaluating the jsonlogic query",
				attrs...)
		}

		return false
	}

	return isJSONLogicTruthy(result)
}

// EvaluateProgressiveRollout is evaluating the progressive rollout for the rule.
func (r *Rule) EvaluateProgressiveRollout(
	key, flagName string,
	evaluationDate time.Time,
) (string, error) {
	progressiveRolloutMaxPercentage := uint32(maxPercentage * PercentageMultiplier)
	hashID := evalcore.BuildHash(flagName, key, progressiveRolloutMaxPercentage)

	variation, err := r.getVariationFromProgressiveRollout(hashID, evaluationDate)
	if err != nil {
		return variation, err
	}

	return variation, nil
}

// EvaluatePercentageRollout is evaluating the percentage rollout for the rule.
//
// The hash modulus is the legacy one: the raw percentages are summed, then scaled and truncated. Changing it would
// move users who already have a variation. The sum used to be done in map iteration order, and float addition is not
// associative, so it was not deterministic for 3 variations or more; it is now done in the bucket order. A hash
// that is beyond the end of the last bucket (the modulus can be one above it because of float rounding) gets the
// last variation that has a share, instead of an error.
func (r *Rule) EvaluatePercentageRollout(key, flagName string) (string, error) {
	if plan := r.percentagePlan(); plan != nil {
		return plan.variation(evalcore.BuildHash(flagName, key, plan.modulus))
	}

	// no current plan: the rule was not validated, or its percentages were replaced after the plan was built
	plan := r.newPercentagePlan()

	return plan.variation(evalcore.BuildHash(flagName, key, plan.modulus))
}

// IsDynamic is a function that allows to know if the rule has a dynamic result or not.
func (r *Rule) IsDynamic() bool {
	if r.ProgressiveRollout != nil {
		return true
	}

	if r.Percentages == nil {
		return false
	}

	percentages := *r.Percentages
	if len(percentages) == 0 {
		return false
	}

	for _, percentage := range percentages {
		if percentage == maxPercentage {
			return false
		}
	}

	return true
}

// MergeRules is merging 2 rules.
// It is used when we have to update a rule in a scheduled rollout.
func (r *Rule) MergeRules(updatedRule Rule) {
	if updatedRule.Disable != nil {
		r.Disable = updatedRule.Disable
	}

	if updatedRule.Query != nil {
		r.Query = updatedRule.Query
		r.Resolved = nil
	}

	if updatedRule.VariationResult != nil {
		r.VariationResult = updatedRule.VariationResult
	}

	if updatedRule.OnError != nil {
		r.OnError = updatedRule.OnError
	}

	if updatedRule.ProgressiveRollout != nil {
		rollout := r.GetProgressiveRollout()
		if updatedRule.ProgressiveRollout.Initial != nil {
			rollout.Initial = copyStep(rollout.Initial)
			rollout.Initial.mergeStep(updatedRule.ProgressiveRollout.Initial)
		}

		if updatedRule.ProgressiveRollout.End != nil {
			rollout.End = copyStep(rollout.End)
			rollout.End.mergeStep(updatedRule.ProgressiveRollout.End)
		}

		r.ProgressiveRollout = &rollout
	}

	if updatedRule.Percentages != nil {
		updatedPercentages := updatedRule.GetPercentages()
		mergedPercentages := r.GetPercentages()

		for key, percentage := range updatedPercentages {
			// When you set a negative percentage we are not taking it in consideration.
			if percentage < 0 {
				delete(mergedPercentages, key)

				continue
			}

			mergedPercentages[key] = percentage
		}

		r.Percentages = &mergedPercentages
	}
}

// GetTrimmedQuery returns the query to compile: a rules-format query is joined on one line, a JsonLogic query is
// returned as written, because joining its lines would merge its tokens.
func (r *Rule) GetTrimmedQuery() string {
	raw := r.GetQuery()

	return trimmedQueryOf(raw, queryFormatOf(raw))
}

// trimmedQueryOf returns the text of raw that is validated and compiled, given its format.
func trimmedQueryOf(raw string, format QueryFormat) string {
	if format == JSONLogicQueryFormat {
		return raw
	}

	return evalcore.StrTrim(raw)
}

// GetQueryFormat is returning the format used for the query.
func (r *Rule) GetQueryFormat() QueryFormat {
	return queryFormatOf(r.GetQuery())
}

// queryFormatOf returns the format of a query as written: JsonLogic when it is a JSON object, whitespace included.
func queryFormatOf(query string) QueryFormat {
	if evalcore.IsJSONObject(query) {
		return JSONLogicQueryFormat
	}

	return NikunjyQueryFormat
}

// GetQuery returns the query of the rule.
func (r *Rule) GetQuery() string {
	if r.Query == nil {
		return ""
	}

	return *r.Query
}

// GetVariationResult returns the variation returned when the rule matches.
func (r *Rule) GetVariationResult() string {
	if r.VariationResult == nil {
		return ""
	}

	return *r.VariationResult
}

// GetName returns the name of the rule.
func (r *Rule) GetName() string {
	if r.Name == nil {
		return ""
	}

	return *r.Name
}

// GetPercentages returns the percentage of each variation in the rule.
func (r *Rule) GetPercentages() map[string]float64 {
	if r.Percentages == nil {
		return map[string]float64{}
	}

	return *r.Percentages
}

// IsDisable reports whether the rule is disabled.
func (r *Rule) IsDisable() bool {
	if r.Disable == nil {
		return false
	}

	return *r.Disable
}

// copyStep returns a copy of the step that is safe to edit: an empty step for nil (a rollout that sets only one of
// its two steps), so a merge never reaches a nil step nor edits one that the flag shares.
func copyStep(step *ProgressiveRolloutStep) *ProgressiveRolloutStep {
	if step == nil {
		return &ProgressiveRolloutStep{}
	}

	c := *step

	return &c
}

// GetProgressiveRollout returns the progressive rollout configuration of the rule.
func (r *Rule) GetProgressiveRollout() ProgressiveRollout {
	if r.ProgressiveRollout == nil {
		return ProgressiveRollout{
			Initial: &ProgressiveRolloutStep{},
			End:     &ProgressiveRolloutStep{},
		}
	}

	return *r.ProgressiveRollout
}

// evaluateWith is Evaluate reading the context through queryCtx, which the caller can share
// across the rules of a flag.
func (r *Rule) evaluateWith(key string, queryCtx *queryContext, flagName string, isDefault bool,
) (string, error) {
	ctx := queryCtx.ctx
	queryCtx.flagName, queryCtx.ruleName = flagName, r.Name
	// Only require key if this rule needs bucketing
	if key == "" && r.RequiresBucketing() {
		return "", errEvaluateRuleNoKey
	}

	// check that we have an evaluation context
	if ctx == nil {
		return "", errEvaluateRuleNoEvaluation
	}

	// Check if the rule applies for this user
	ruleApply := isDefault
	if !ruleApply {
		// a disabled rule never applies: its query is not evaluated, so it does not look a segment up
		if r.IsDisable() {
			return "", errRuleNotApply
		}

		ruleApply = r.evaluateQuery(queryCtx)
	}

	if !ruleApply {
		return "", errRuleNotApply
	}

	return r.evaluateOutcome(key, flagName, queryCtx)
}

// evaluateOutcome returns the variation of a rule that applies: the one of its progressive rollout, its
// percentage rollout or its fixed variation.
func (r *Rule) evaluateOutcome(key, flagName string, queryCtx *queryContext) (string, error) {
	if r.ProgressiveRollout != nil {
		if key == "" {
			return "", errProgressiveRolloutRequiresA
		}

		// only the progressive rollout depends on the date: the clock is not read for the other rules.
		return r.EvaluateProgressiveRollout(key, flagName, queryCtx.svc.evaluationDate(queryCtx.ctx))
	}

	if r.Percentages != nil && len(r.GetPercentages()) > 0 {
		if key == "" {
			return "", errPercentageRolloutRequiresA
		}

		return r.EvaluatePercentageRollout(key, flagName)
	}

	if r.VariationResult != nil {
		return r.GetVariationResult(), nil
	}

	return "", errErrorInTheConfiguration
}

// evaluateQuery evaluates the query of the rule. A rule that was validated holds its resolved query, which is
// evaluated without any lookup; any other query is read through the compiled query memo.
func (r *Rule) evaluateQuery(queryCtx *queryContext) bool {
	// a replaced query is not the resolved one
	if res := r.Resolved; res != nil && r.Query != nil && res.raw == *r.Query {
		return r.evaluateResolved(res, queryCtx)
	}

	compiled := queryCtx.svc.compiledQuery(r.GetQuery())
	if compiled.segments {
		return r.evaluateSegments(compiled, queryCtx)
	}

	return evaluateRule(compiled, queryCtx)
}

func (r *Rule) getVariationFromProgressiveRollout(
	hash uint32,
	evaluationDate time.Time,
) (string, error) {
	isRolloutValid := r.ProgressiveRollout.isValid()

	if !isRolloutValid {
		return "", errErrorInTheProgressive
	}

	if evaluationDate.Before(r.ProgressiveRollout.Initial.Date.Time) {
		return *r.ProgressiveRollout.Initial.Variation, nil
	}

	// We are between initial and end
	initialPercentage := r.ProgressiveRollout.Initial.getPercentage() * PercentageMultiplier
	// The rule is shared by all the evaluations of the flag (concurrently): it must never be
	// written here, an end percentage outside of ]0, 100] means 100.
	endPercentage := r.ProgressiveRollout.End.getPercentage()
	if endPercentage == 0 || endPercentage > 100 {
		endPercentage = 100
	}

	endPercentage *= PercentageMultiplier
	// The durations are exact: a ramp that starts and ends inside one second (isValid only asks for the end after the
	// beginning) has a total above zero, where whole seconds would divide by zero.
	total := r.ProgressiveRollout.End.Date.Sub(r.ProgressiveRollout.Initial.Date.Time).Seconds()
	percentage := endPercentage - initialPercentage

	var currentPercentage float64
	// Cap the percentage at endPercentage if evaluation date is at or after end date
	if !evaluationDate.Before(r.ProgressiveRollout.End.Date.Time) {
		currentPercentage = endPercentage
	} else {
		elapsed := evaluationDate.Sub(r.ProgressiveRollout.Initial.Date.Time).Seconds()
		currentPercentage = elapsed*(percentage/total) + initialPercentage
	}

	currentPercentage = clampRamp(currentPercentage, initialPercentage, endPercentage)

	// The percentage represents how many users get the END variation
	// Users with hash < currentPercentage get END variation
	// Users with hash >= currentPercentage get INITIAL variation
	if hash < uint32(currentPercentage) {
		return r.ProgressiveRollout.End.getVariation(), nil
	}

	return r.ProgressiveRollout.Initial.getVariation(), nil
}

// clampRamp keeps the computed percentage of a ramp between its two endpoints, because float rounding can take it past
// one of them, and then inside [0, 100]. A non-finite endpoint gets the second bound only, because min and max of a
// NaN are NaN.
func clampRamp(current, initial, end float64) float64 {
	if isFinite(initial) && isFinite(end) {
		current = min(max(current, min(initial, end)), max(initial, end))
	}

	return min(max(current, 0), maxProgressivePercentage*PercentageMultiplier)
}

func isFinite(f float64) bool {
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}

// isValid reports whether the rollout has everything it needs: both steps with a date and a variation, the end
// after the beginning.
func (p *ProgressiveRollout) isValid() bool {
	return p != nil &&
		p.Initial != nil &&
		p.Initial.Date != nil &&
		p.Initial.Variation != nil &&
		p.End != nil &&
		p.End.Date != nil &&
		p.End.Variation != nil &&
		p.End.Date.After(p.Initial.Date.Time)
}

// MergeSetOfRules is taking a collection of rules and merge it with the updates
// from a schedule steps.
// If you want to edit a rule this rule should have a name already to be able to
// target the updates to the right place.
func MergeSetOfRules(initialRules, updates []Rule) *[]Rule {
	collection := initialRules
	modified := make(map[string]Rule, 0)

	for _, update := range updates {
		// an update with no name, or an empty one, names no rule: it is added, it never edits one
		if name := update.GetName(); name != "" {
			modified[name] = update
		}
	}

	// the names of the rules that an update edited, so that the update is not added as well
	mergedUpdates := make(map[string]struct{}, len(modified))

	for index, rule := range collection {
		if update, ok := modified[rule.GetName()]; ok {
			rule.MergeRules(update)
			collection[index] = rule
			mergedUpdates[rule.GetName()] = struct{}{}
		}
	}

	for _, update := range updates {
		if _, merged := mergedUpdates[update.GetName()]; !merged {
			// The rule is edited by the following updates (see MergeRules): it must not share its
			// percentages and progressive rollout with the update, which is read by every evaluation.
			collection = append(collection, cloneRuleForMerge(update))
		}
	}

	return &collection
}

// cloneRuleForMerge copies what MergeRules edits in place (the percentages and the steps of the
// progressive rollout), the other fields are replaced and never edited.
func cloneRuleForMerge(r Rule) Rule {
	if r.Percentages != nil {
		p := maps.Clone(*r.Percentages)
		r.Percentages = &p
	}

	if r.ProgressiveRollout != nil {
		rollout := *r.ProgressiveRollout
		if rollout.Initial != nil {
			initial := *rollout.Initial
			rollout.Initial = &initial
		}

		if rollout.End != nil {
			end := *rollout.End
			rollout.End = &end
		}

		r.ProgressiveRollout = &rollout
	}

	return r
}
