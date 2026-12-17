package flagdef

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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

// errorClassAttr is the type of an error for a log line, never its text: the text of an evaluation error can hold
// values of the evaluation context.
func errorClassAttr(err error) slog.Attr {
	return slog.String(errorLiteral, valueType(err))
}

// valueType is the type name of a value, for a log line that must not carry the value.
func valueType(value any) string { return fmt.Sprintf("%T", value) }

const (
	// maxPercentage is the percentage that selects every user.
	maxPercentage = 100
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

// QueryFormat is the query language of the rules.
type QueryFormat = string

const (
	// NikunjyQueryFormat is the query format of the Nikunjy query language.
	NikunjyQueryFormat QueryFormat = "nikunjy"
	// JSONLogicQueryFormat is the query format of JSON Logic queries.
	JSONLogicQueryFormat QueryFormat = "jsonlogic"
)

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

	// QueryHash is the hash of Query that InternalFlag.IsValid computes once, when the flag is
	// loaded, to find the evaluator of the query without hashing it for every evaluation.
	// It is derived data: it is never read from or written to a configuration. It is exported
	// only because the notifier compares flags with cmp.Equal, which rejects unexported
	// fields. The hash is seeded by the Service that computed it and only leads to the evaluator of that Service, so it
	// never leaves the process and the comparison of flags leaves it out, as it does Resolved.
	QueryHash uint64 `json:"-" jsonschema:"-" toml:"-" yaml:"-"`
}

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

// errRuleNotApply is returned by evaluate when the rule does not apply to the context.
// It is a sentinel to avoid allocating a RuleNotApplyError for every non-matching rule.
var errRuleNotApply = errors.New("rule does not apply")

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
	attrs *attributeSource
	// typed holds the decoded JSON form of the typed objects of the context that the evaluation read, see
	// typedAttribute.
	typed                map[string]typedObject
	parsedEvalCtxAsBytes []byte
	// segmentStatus is the health of the segment lookups of the evaluation.
	segmentStatus segment.Status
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

		if q.attrs != nil {
			// from the parts that the queries read, so the context is read once whatever the formats of the queries
			q.parsedEvalCtxAsMap = evalcore.AttributeMap(q.attrs.custom, q.attrs.key, q.attrs.anonymous)

			return q.parsedEvalCtxAsMap
		}

		q.parsedEvalCtxAsMap = evalcore.ContextToMap(q.ctx)
	}

	return q.parsedEvalCtxAsMap
}

// attributeSource is the attribute map of the queries (see [evalcore.ContextToMap]) read where it is: the custom
// attributes of the context, with the names that the map sets on top of them. Nothing is copied. The attributes are
// read only, as the map was, so every rule of the flag, and every flag of a prepared request, may read it.
type attributeSource struct {
	custom    map[string]any
	keyBox    any
	key       string
	anonymous bool
	keyBoxed  bool
	// direct says custom already is the map of the queries, names included.
	direct bool
}

// Attribute returns what the map of [evalcore.ContextToMap] holds for the name: the targeting key under "key" and
// "targetingKey", the anonymous status (a bool, false for an attribute of another type) under "anonymous", and the
// custom attribute of any other name.
func (s *attributeSource) Attribute(name string) any {
	if s.direct {
		return s.custom[name]
	}

	switch name {
	case "anonymous":
		return s.anonymous
	case "key", "targetingKey":
		if !s.keyBoxed {
			s.keyBox, s.keyBoxed = s.key, true
		}

		return s.keyBox
	default:
		return s.custom[name]
	}
}

// source returns the attributes of the context for the queries, read in place on first use.
func (q *queryContext) source() *attributeSource {
	if q.attrs == nil {
		if q.prepared != nil {
			// the map of the request is shared by its flags: so is its source
			q.attrs = q.prepared.querySource()

			return q.attrs
		}

		if q.parsedEvalCtxAsMap != nil {
			// the map is built already: read it, the context is not read again
			q.attrs = &attributeSource{
				custom: q.parsedEvalCtxAsMap, key: "", anonymous: false, keyBox: nil, keyBoxed: false, direct: true,
			}

			return q.attrs
		}

		q.attrs = &attributeSource{
			custom: q.ctx.GetCustom(), key: q.ctx.GetKey(), anonymous: q.ctx.IsAnonymous(), keyBox: nil,
			keyBoxed: false, direct: false,
		}
	}

	return q.attrs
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

// dataOnce is the context decoded from its JSON form, which is the only shape JsonLogic accepts.
func (q *queryContext) dataOnce() (any, error) {
	if q.parsedEvalCtxAsData == nil {
		// Common case: the context only has JSON-like values, so what the encoding would
		// produce is built directly (the result is the same, without marshalling and parsing).
		if data, ok := asJSONData(q.mapOnce(), 0); ok {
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
		evaluator, err := queryCtx.svc.nikunjy.Get(query)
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
	percentage := r.GetPercentages()

	// we need to sort the names to be sure we are constantly affecting the users to the same bucket.
	// Map are not ordered in GO, so we have to order the variationNames to be able to compute the same numbers for the
	// buckets every time we are in this function.
	var buf [16]string

	names := buf[:0]
	for k := range percentage {
		names = append(names, k)
	}

	slices.Sort(names)

	// HACK: we are iterating in reverse order to support the legacy format of the flags (before 1.0.0) and to be sure
	// to always have "True" before "False"
	sum := float64(0)
	for _, name := range slices.Backward(names) {
		sum += percentage[name]
	}

	hash := evalcore.BuildHash(flagName, key, uint32(sum*PercentageMultiplier))

	return variationFromBuckets(percentage, names, hash)
}

// IsDynamic is a function that allows to know if the rule has a dynamic result or not.
func (r *Rule) IsDynamic() bool {
	hasPercentage100 := false

	for _, percentage := range r.GetPercentages() {
		if percentage == maxPercentage {
			hasPercentage100 = true

			break
		}
	}

	return r.ProgressiveRollout != nil ||
		(r.Percentages != nil && len(r.GetPercentages()) > 0 && !hasPercentage100)
}

func variationFromBuckets(percentage map[string]float64, names []string, hash uint32) (string, error) {
	start := float64(0)
	last := ""

	for _, name := range slices.Backward(names) {
		pct := percentage[name]

		end := start + (pct * PercentageMultiplier)
		if uint32(start) <= hash && uint32(end) > hash {
			return name, nil
		}

		if pct > 0 {
			last = name
		}

		start = end
	}

	if last != "" {
		// the hash is beyond the end of the last bucket: rounding of the modulus, the last bucket takes it.
		return last, nil
	}

	return "", errImpossibleToFindThe
}

// MergeRules is merging 2 rules.
// It is used when we have to update a rule in a scheduled rollout.
func (r *Rule) MergeRules(updatedRule Rule) {
	if updatedRule.Disable != nil {
		r.Disable = updatedRule.Disable
	}

	if updatedRule.Query != nil {
		r.Query = updatedRule.Query
		r.QueryHash = 0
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
			rollout.Initial.mergeStep(updatedRule.ProgressiveRollout.Initial)
		}

		if updatedRule.ProgressiveRollout.End != nil {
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

// evaluateQuery evaluates the query of the rule. A nikunjy query that was validated with its
// rule has its evaluator found by the hash that validation saved in the rule, which does not
// read the query. Any other query is read through the compiled query cache.
func (r *Rule) evaluateQuery(queryCtx *queryContext) bool {
	// a query that was resolved with the rule is evaluated without any lookup; a replaced query is not the resolved one
	if res := r.Resolved; res != nil && r.Query != nil && res.raw == *r.Query {
		return r.evaluateResolved(res, queryCtx)
	}

	if r.QueryHash != 0 { // the rule was validated
		raw := r.GetQuery()
		if ev := queryCtx.svc.nikunjy.Lookup(r.QueryHash, raw); ev != nil {
			if ev.HasSegments() {
				return r.evaluateNikunjySegments(ev, raw, queryCtx)
			}

			return evaluateNikunjy(ev, raw, queryCtx)
		}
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
	nbSec := r.ProgressiveRollout.End.Date.Unix() - r.ProgressiveRollout.Initial.Date.Unix()
	percentage := endPercentage - initialPercentage
	percentPerSec := percentage / float64(nbSec)

	var currentPercentage float64
	// Cap the percentage at endPercentage if evaluation date is at or after end date
	if !evaluationDate.Before(r.ProgressiveRollout.End.Date.Time) {
		currentPercentage = endPercentage
	} else {
		c := evaluationDate.Unix() - r.ProgressiveRollout.Initial.Date.Unix()
		currentPercentage = float64(c)*percentPerSec + initialPercentage
	}

	// The percentage represents how many users get the END variation
	// Users with hash < currentPercentage get END variation
	// Users with hash >= currentPercentage get INITIAL variation
	if hash < uint32(currentPercentage) {
		return r.ProgressiveRollout.End.getVariation(), nil
	}

	return r.ProgressiveRollout.Initial.getVariation(), nil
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
		ruleName := update.Name
		if ruleName != nil {
			modified[update.GetName()] = update
		}
	}

	mergedUpdates := make([]string, 0)

	for index, rule := range collection {
		if _, ok := modified[rule.GetName()]; ok {
			rule.MergeRules(modified[rule.GetName()])
			collection[index] = rule
			mergedUpdates = append(mergedUpdates, rule.GetName())
		}
	}

	for _, update := range updates {
		if !evalcore.Contains(mergedUpdates, update.GetName()) {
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
