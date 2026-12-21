package flagspec

import (
	"cmp"
	"encoding/json/jsontext"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// DefaultMaxObjects is the default bound on the number of objects of a Document (validation and memory). The
// relay makes it a setting with the same default; pass WithMaxObjects to change it.
const DefaultMaxObjects = 20000

// The limits the relay reader applies to what it downloads.
const (
	// DefaultMaxObjectBytes is the largest size of one object (16 MiB).
	DefaultMaxObjectBytes int64 = 16 << 20
	// DefaultMaxTotalBytes is the largest sum of the sizes of the distinct objects of a Document (1 GiB).
	DefaultMaxTotalBytes int64 = 1 << 30
)

const (
	maxNameLen = 63
	// percentageMultiplier is the engine's scale of a percentage; the scaled sum must fit a uint32.
	percentageMultiplier = 1000
)

const typeNumber = "number"

// NamePattern is the rule for the name of a flag set, a connection, an exporter, a notifier, a listener and an
// object.
const NamePattern = "^[a-z][a-z0-9-]{0,62}$"

// ValidateOption changes how a Validate function checks.
type ValidateOption func(*validateConfig)

type validateConfig struct {
	maxObjects int
}

// objectNames are the names of the objects of a Document that flag sets can reference, by kind.
type objectNames struct {
	flags    map[string]struct{}
	segments map[string]struct{}
}

// flagCheck validates one flag; variations are the ones rules are checked against.
type flagCheck struct {
	probs      *problems
	variations map[string]any
	owner      entry
}

// WithMaxObjects sets the largest number of objects a Document may list (default DefaultMaxObjects). A value
// of zero or less keeps the default.
func WithMaxObjects(limit int) ValidateOption {
	return func(cfg *validateConfig) {
		if limit > 0 {
			cfg.maxObjects = limit
		}
	}
}

// docEntry is the entry of a problem of the document as a whole.
func docEntry() entry {
	return entry{kind: EntryDocument, name: "", index: NoIndex}
}

// Validate runs the checks the relay runs on a Document (an empty header means the current one).
//
// A wrong kind or an unsupported apiVersion rejects the document whole (*KindError, *UnsupportedVersionError,
// both match ErrInvalid too). Every other problem is a *ValidationError whose FieldErrors name the entry, so a
// caller can keep the good entries: an object with a problem is one that has a FieldError of Kind EntryObject
// with its Index. Of two objects with one name the first keeps it and the later one has the problem. An
// object with a newer content version is an entry problem (CodeUnsupportedVersion), not a failure of the
// Document.
func Validate(doc *Document, opts ...ValidateOption) error {
	if doc == nil {
		return ErrNilDocument
	}

	cfg := validateConfig{maxObjects: DefaultMaxObjects}
	for _, opt := range opts {
		opt(&cfg)
	}

	err := checkHeader(cmp.Or(doc.APIVersion, APIVersion), cmp.Or(doc.Kind, DocumentKindManifest),
		DocumentKindManifest)
	if err != nil {
		return err
	}

	var probs problems

	if doc.Channel == "" {
		probs.addf(docEntry(), CodeMissingValue, "channel", "is required")
	}

	if doc.Generation < 1 {
		probs.addf(docEntry(), CodeInvalidValue, "generation", "must be at least 1")
	}

	if len(doc.Objects) > cfg.maxObjects {
		probs.addf(docEntry(), CodeTooManyObjects, "objects", "has %d entries, the limit is %d",
			len(doc.Objects), cfg.maxObjects)
	}

	seen := make(map[string]struct{}, len(doc.Objects))

	for i := range doc.Objects {
		obj := &doc.Objects[i]
		owner := entry{kind: EntryObject, name: obj.Name, index: i}
		path := "objects[" + strconv.Itoa(i) + "]"

		if _, dup := seen[obj.Name]; dup {
			probs.addf(owner, CodeDuplicateName, path+".name", "duplicate name %q", obj.Name)
		}

		seen[obj.Name] = struct{}{}

		validateDocObject(&probs, owner, path, obj)
	}

	return probs.err()
}

func validateDocObject(probs *problems, owner entry, path string, obj *Object) {
	if !ValidName(obj.Name) {
		probs.addf(owner, CodeInvalidName, path+".name", "%q does not match ^[a-z][a-z0-9-]{0,62}$", obj.Name)
	}

	validateKindFormat(probs, owner, path, obj)

	if obj.Connection == "" {
		probs.addf(owner, CodeMissingValue, path+".connection", "is required")
	}

	if obj.Key == "" {
		probs.addf(owner, CodeMissingValue, path+".key", "is required")
	}

	switch {
	case obj.Version < 0:
		probs.addf(owner, CodeInvalidValue, path+".version", "must not be negative")
	case obj.Version > ObjectVersion1:
		probs.addf(owner, CodeUnsupportedVersion, path+".version", "%d is not supported", obj.Version)
	}

	if obj.Size < 0 {
		probs.addf(owner, CodeInvalidValue, path+".size", "must not be negative")
	}

	err := validChecksum(obj.Checksum)
	if err != nil {
		probs.addf(owner, CodeInvalidChecksum, path+".checksum", "%s", err.Error())
	}
}

func validateKindFormat(probs *problems, owner entry, path string, obj *Object) {
	switch obj.Kind {
	case KindFlags:
		if obj.Format != FormatYAML && obj.Format != FormatJSON && obj.Format != FormatTOML {
			probs.addf(owner, CodeInvalidValue, path+".format", "%q is not yaml, json or toml", obj.Format)
		}
	case KindFlagSets, KindSegments:
		if obj.Format != FormatYAML && obj.Format != FormatJSON {
			probs.addf(owner, CodeInvalidValue, path+".format", "%q is not yaml or json", obj.Format)
		}
	default:
		probs.addf(owner, CodeInvalidValue, path+".kind", "%q is not flags, flagSets or segments", obj.Kind)
	}
}

// ValidateFlagSet checks a flag-set document. When doc is not nil every source must name an object of kind
// flags of it. Header failures are returned as for Validate.
//
// Problems name the flag set (Kind EntryFlagSet, Name, Index) so a caller can keep the good flag sets. Of two
// flag sets with one name, and of an API key held by two flag sets, the first in document order keeps it and
// the later flag set has the problem (CodeDuplicateName, CodeDuplicateKey). The text of an API key is never
// printed.
func ValidateFlagSet(set *FlagSetFile, doc *Document) error {
	if set == nil {
		return ErrNilDocument
	}

	err := checkHeader(cmp.Or(set.APIVersion, APIVersion), cmp.Or(set.Kind, DocumentKindFlagSet),
		DocumentKindFlagSet)
	if err != nil {
		return err
	}

	var probs problems

	objects := objectNamesOf(doc)
	names := map[string]string{}
	keys := map[string]string{}

	validateFlagSetDocs(&probs, "", set, doc != nil, &objects, names, keys)

	return probs.err()
}

// ValidateFlagSets checks a set of flag-set documents together, as the relay sees them: the flag sets of
// every document share one namespace. On top of what ValidateFlagSet checks per document, a flag-set name used in
// two documents is CodeDuplicateName and an API key held by flag sets of two documents is CodeDuplicateKey.
// The first in document order keeps the name or key and the later flag set has the problem. Paths are prefixed
// with the position of the document (documents[1].flagSets[0].apiKeys[0]) and a duplicate key names the path of
// the first use, never the text of the key. When doc is not nil every source must resolve in it.
func ValidateFlagSets(sets []*FlagSetFile, doc *Document) error {
	var probs problems

	objects := objectNamesOf(doc)
	names := map[string]string{}
	keys := map[string]string{}

	for i, set := range sets {
		if set == nil {
			return ErrNilDocument
		}

		err := checkHeader(cmp.Or(set.APIVersion, APIVersion), cmp.Or(set.Kind, DocumentKindFlagSet),
			DocumentKindFlagSet)
		if err != nil {
			return err
		}

		validateFlagSetDocs(&probs, "documents["+strconv.Itoa(i)+"].", set, doc != nil, &objects, names, keys)
	}

	return probs.err()
}

func objectNamesOf(doc *Document) objectNames {
	names := objectNames{flags: map[string]struct{}{}, segments: map[string]struct{}{}}

	if doc != nil {
		for i := range doc.Objects {
			switch doc.Objects[i].Kind {
			case KindFlags:
				names.flags[doc.Objects[i].Name] = struct{}{}
			case KindSegments:
				names.segments[doc.Objects[i].Name] = struct{}{}
			}
		}
	}

	return names
}

// validateFlagSets checks the flag sets of one document; names and keys map a name or key to the path of its
// first use and are shared by all the documents of a set.
func validateFlagSetDocs(
	probs *problems,
	prefix string,
	doc *FlagSetFile,
	resolve bool,
	objects *objectNames,
	names, keys map[string]string,
) {
	for i := range doc.FlagSets {
		set := &doc.FlagSets[i]
		owner := entry{kind: EntryFlagSet, name: set.Name, index: i}
		path := prefix + "flagSets[" + strconv.Itoa(i) + "]"

		if !ValidName(set.Name) {
			probs.addf(owner, CodeInvalidName, path+".name", "%q does not match ^[a-z][a-z0-9-]{0,62}$", set.Name)
		}

		if first, dup := names[set.Name]; dup {
			probs.addf(owner, CodeDuplicateName, path+".name", "duplicate name %q, first used at %s", set.Name, first)
		} else {
			names[set.Name] = path + ".name"
		}

		validateSources(probs, owner, path, set, resolve, objects.flags)
		validateSegmentSources(probs, owner, path, set, resolve, objects.segments)
		validateAPIKeys(probs, owner, path, set, keys)
	}
}

func validateSources(
	probs *problems,
	owner entry,
	path string,
	set *FlagSet,
	resolve bool,
	flagObjects map[string]struct{},
) {
	if len(set.Sources) == 0 {
		probs.addf(owner, CodeMissingValue, path+".sources", "needs at least one source")
	}

	for i, source := range set.Sources {
		if _, ok := flagObjects[source]; resolve && !ok {
			probs.addf(owner, CodeUnresolvedSource, path+".sources["+strconv.Itoa(i)+"]",
				"%q is not an object of kind flags in the document", source)
		}
	}
}

// validateSegmentSources checks the segment sources of a flag set: each is the name of an object of kind segments,
// and listed once.
func validateSegmentSources(
	probs *problems,
	owner entry,
	path string,
	set *FlagSet,
	resolve bool,
	segmentObjects map[string]struct{},
) {
	listed := map[string]struct{}{}

	for i, source := range set.SegmentSources {
		sourcePath := path + ".segmentSources[" + strconv.Itoa(i) + "]"

		if _, ok := segmentObjects[source]; resolve && !ok {
			probs.addf(
				owner,
				CodeUnresolvedSource,
				sourcePath,
				"%q is not an object of kind segments in the document",
				source,
			)
		}

		if _, dup := listed[source]; dup {
			probs.addf(owner, CodeDuplicateName, sourcePath, "%q is listed twice", source)
		}

		listed[source] = struct{}{}
	}
}

// validateAPIKeys checks the keys of one flag set; keys maps a key to the path of its first use.
func validateAPIKeys(probs *problems, owner entry, path string, set *FlagSet, keys map[string]string) {
	for i, key := range set.APIKeys {
		keyPath := path + ".apiKeys[" + strconv.Itoa(i) + "]"

		if key == "" {
			probs.addf(owner, CodeInvalidValue, keyPath, "is empty")

			continue
		}

		if first, dup := keys[key]; dup {
			probs.addf(owner, CodeDuplicateKey, keyPath, "duplicate of %s", first)

			continue
		}

		keys[key] = keyPath
	}
}

// ValidateFlags checks a flag file with the structural rules of the engine's own validation, so that a flag
// accepted here is not dropped when the relay loads it: variations present, not null and all of one type, a
// default rule, enabled targeting rules with a query and an outcome, declared variations, valid percentages
// (finite, not negative, a non-zero sum), complete progressive rollouts (both steps, variations), and the same
// checks on scheduled steps (whose rules may be partial updates of a named rule). A disabled targeting rule is not
// checked. It does not compile queries; the engine does.
//
// Problems have Kind EntryFlag and the flag name in Name, so a caller can keep the good flags.
func ValidateFlags(flags Flags) error {
	var probs problems

	names := slices.Sorted(maps.Keys(flags))

	for _, name := range names {
		check := flagCheck{probs: &probs, owner: entry{kind: EntryFlag, name: name, index: NoIndex}, variations: nil}

		if name == "" {
			probs.addf(check.owner, CodeInvalidName, "", "flag name is empty")
		}

		flag := flags[name]
		check.flag(name, &flag)
	}

	return probs.err()
}

func (c *flagCheck) flag(name string, flag *Flag) {
	c.variations = flag.Variations

	if len(flag.Variations) == 0 {
		c.probs.addf(c.owner, CodeMissingValue, name+".variations", "is required")
	}

	c.variationTypes(name+".variations", flag.Variations)

	if flag.DefaultRule == nil {
		c.probs.addf(c.owner, CodeMissingValue, name+".defaultRule", "is required")
	}

	c.rule(name+".defaultRule", flag.DefaultRule, true, false)

	for i := range flag.Targeting {
		c.rule(name+".targeting["+strconv.Itoa(i)+"]", &flag.Targeting[i], false, false)
	}

	for i := range flag.ScheduledRollout {
		c.step(name+".scheduledRollout["+strconv.Itoa(i)+"]", flag.Variations, &flag.ScheduledRollout[i])
	}
}

// step checks a scheduled step: its rules may update a named rule, so they are checked as partial.
func (c *flagCheck) step(path string, flagVariations map[string]any, step *ScheduledStep) {
	// A step without a date is accepted, as GO Feature Flag accepts it: it never applies. The engine warns about it
	// when it validates the flag.
	c.variations = flagVariations

	if len(step.Variations) > 0 {
		c.variations = step.Variations
		c.variationTypes(path+".variations", step.Variations)
	}

	c.rule(path+".defaultRule", step.DefaultRule, true, true)

	for i := range step.Targeting {
		c.rule(path+".targeting["+strconv.Itoa(i)+"]", &step.Targeting[i], false, true)
	}
}

// variationTypes checks that no variation is null and that all have the same JSON type.
func (c *flagCheck) variationTypes(path string, variations map[string]any) {
	names := slices.Sorted(maps.Keys(variations))

	expected := ""

	for _, name := range names {
		kind := c.variationKind(path, name, variations[name])
		if kind == "" {
			continue
		}

		if expected == "" {
			expected = kind

			continue
		}

		if kind != expected {
			c.probs.addf(c.owner, CodeInvalidValue, path+"."+name, "all variations must have the same type")
		}
	}
}

// supportedValues runs the check of the type of each value, and no other check of the variations.
func (c *flagCheck) supportedValues(path string, variations map[string]any) {
	for _, name := range slices.Sorted(maps.Keys(variations)) {
		c.variationKind(path, name, variations[name])
	}
}

// variationKind is the one check of the type of a variation value, for the loader and for the validation of the
// endpoint and the CLI (see [ValidateVariationValues]): the JSON type of the value, or "" and a problem when the
// relay cannot serve it.
func (c *flagCheck) variationKind(path, name string, value any) string {
	kind := variationType(value)
	if kind == "" {
		c.probs.addf(c.owner, CodeInvalidValue, path+"."+name, "must have a value of a supported type, not null")
	}

	return kind
}

// ValidateVariationValues reports the variation values (of the flags and of their scheduled steps) that the loader
// refuses for their type: the same check as [ValidateFlags] makes, and no other. A caller whose own validation
// accepts a value the loader refuses (an integer above the int64 range) calls it, so that the two cannot drift.
func ValidateVariationValues(flags Flags) error {
	var probs problems

	for _, name := range slices.Sorted(maps.Keys(flags)) {
		check := flagCheck{probs: &probs, owner: entry{kind: EntryFlag, name: name, index: NoIndex}, variations: nil}
		flag := flags[name]

		check.supportedValues(name+".variations", flag.Variations)

		for i := range flag.ScheduledRollout {
			path := name + ".scheduledRollout[" + strconv.Itoa(i) + "].variations"
			check.supportedValues(path, flag.ScheduledRollout[i].Variations)
		}
	}

	return probs.err()
}

// isJSONNumber reports whether text is exactly a JSON number (no sign other than "-", no leading zeros, not a
// string, list or literal).
func isJSONNumber(text string) bool {
	if text == "" || text[0] != '-' && (text[0] < '0' || text[0] > '9') {
		return false
	}

	return validJSON([]byte(text))
}

// jsonNumberType types a number literal (a [jsontext.Value] that holds a JSON number) as the writers would write it:
// a JSON number in range, and an integer within the int64 range (the engine's YAML loader does not type a larger one).
func jsonNumberType(number jsontext.Value) string {
	text := string(number)

	_, err := jsonNumber(text)
	if err != nil || !isJSONNumber(text) {
		return ""
	}

	if !strings.ContainsAny(text, ".eE") {
		_, err = strconv.ParseInt(text, 10, 64)
		if err != nil {
			return ""
		}
	}

	return typeNumber
}

// uintType: the engine reads an integer above the int64 range as a type it does not know.
func uintType(value uint64) string {
	if value > math.MaxInt64 {
		return ""
	}

	return typeNumber
}

func variationType(value any) string {
	switch typed := value.(type) {
	case string:
		return "string"
	case bool:
		return "bool"
	case int, int8, int16, int32, int64, uint8, uint16, uint32, float32, float64:
		return typeNumber
	case jsontext.Value:
		return jsonNumberType(typed)
	case uint:
		return uintType(uint64(typed))
	case uint64:
		return uintType(typed)
	case []any:
		return "list"
	case map[string]any:
		return "object"
	default:
		return ""
	}
}

func (c *flagCheck) declared(path, name string) {
	if _, ok := c.variations[name]; !ok {
		c.probs.addf(c.owner, CodeUndeclaredVariation, path, "variation %q is not declared", name)
	}
}

// rule checks a rule. partial is set for the rules of a scheduled step: they may leave out what the rule they
// update already has.
func (c *flagCheck) rule(path string, rule *Rule, isDefault, partial bool) {
	if rule == nil {
		return
	}

	if !isDefault && rule.Disable != nil && *rule.Disable {
		c.onError(path, rule) // the rest of a disabled rule is not checked, its onError is

		return
	}

	if !partial {
		c.outcome(path, rule, isDefault)
	}

	c.onError(path, rule)
	c.percentages(path, rule)
	c.progressive(path+".progressiveRollout", rule.ProgressiveRollout, partial)

	if rule.Percentage == nil && rule.ProgressiveRollout == nil && rule.Variation != nil {
		c.declared(path+".variation", *rule.Variation)
	}
}

// onError checks that the onError of a rule is skip or match.
func (c *flagCheck) onError(path string, rule *Rule) {
	if rule.OnError != nil && *rule.OnError != "skip" && *rule.OnError != "match" {
		c.probs.addf(c.owner, CodeInvalidValue, path+".onError", "must be skip or match, got %q", *rule.OnError)
	}
}

// outcome checks that an enabled targeting rule has a query and that every rule has a way to pick a variation.
func (c *flagCheck) outcome(path string, rule *Rule, isDefault bool) {
	if !isDefault && rule.Query == nil {
		c.probs.addf(c.owner, CodeMissingValue, path+".query", "is required for a targeting rule")
	}

	if rule.Percentage == nil && rule.ProgressiveRollout == nil && rule.Variation == nil {
		c.probs.addf(c.owner, CodeMissingValue, path, "needs a variation, a percentage or a progressiveRollout")
	}
}

func (c *flagCheck) percentages(path string, rule *Rule) {
	if rule.Percentage == nil {
		return
	}

	if len(rule.Percentage) == 0 {
		c.probs.addf(c.owner, CodeInvalidValue, path+".percentage", "must not be empty")

		return
	}

	names := slices.Sorted(maps.Keys(rule.Percentage))

	total := 0.0

	for _, name := range names {
		value := rule.Percentage[name]
		field := path + ".percentage." + name

		c.declared(field, name)

		if value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			c.probs.addf(c.owner, CodeInvalidValue, field, "must be a finite number, not negative")

			continue
		}

		total += value
	}

	switch {
	case total == 0:
		c.probs.addf(c.owner, CodeInvalidValue, path+".percentage", "the sum of the percentages must not be zero")
	case total*percentageMultiplier > math.MaxUint32:
		c.probs.addf(c.owner, CodeInvalidValue, path+".percentage", "the sum of the percentages is too large")
	}
}

func (c *flagCheck) progressive(path string, rollout *ProgressiveRollout, partial bool) {
	if rollout == nil {
		return
	}

	// A scheduled step may bring one half: it merges field by field into the rollout of the rule it names, as GO
	// Feature Flag merges a step at evaluation. The merged check, which is this project's own (GO Feature Flag
	// validates the base flag only), refuses a result that lacks a half.
	if !partial && (rollout.Initial == nil || rollout.End == nil) {
		c.probs.addf(c.owner, CodeMissingValue, path, "needs initial and end")

		return
	}

	if rollout.Initial != nil {
		c.rolloutStep(path+".initial", rollout.Initial, partial)
	}

	if rollout.End != nil {
		c.rolloutStep(path+".end", rollout.End, partial)
	}

	// An end date that is not after the initial one is accepted, as GO Feature Flag accepts it: the rule then has no
	// rollout to follow and an evaluation of it fails. The engine warns about it when it validates the flag.
	initial, end := rollout.Initial, rollout.End
	if initial != nil && end != nil && initial.Percentage != nil && end.Percentage != nil &&
		*end.Percentage < *initial.Percentage {
		c.probs.addf(c.owner, CodeInvalidValue, path+".end.percentage", "must not be lower than the initial percentage")
	}
}

// rolloutStep checks one end of a progressive rollout.
func (c *flagCheck) rolloutStep(path string, step *ProgressiveRolloutStep, partial bool) {
	switch {
	case step.Variation != nil:
		c.declared(path+".variation", *step.Variation)
	case !partial:
		c.probs.addf(c.owner, CodeMissingValue, path+".variation", "is required")
	}

	if step.Date == nil && !partial {
		c.probs.addf(c.owner, CodeMissingValue, path+".date", "is required")
	}

	if value := step.Percentage; value != nil && (*value < 0 || math.IsNaN(*value) || math.IsInf(*value, 0)) {
		c.probs.addf(c.owner, CodeInvalidValue, path+".percentage", "must be a finite number, not negative")
	}
}

// ValidName reports whether text matches [NamePattern].
func ValidName(text string) bool {
	if text == "" || len(text) > maxNameLen {
		return false
	}

	for i := range len(text) {
		char := text[i]
		if char >= 'a' && char <= 'z' || i > 0 && (char >= '0' && char <= '9' || char == '-') {
			continue
		}

		return false
	}

	return true
}

func isLowerHex(text string, length int) bool {
	if len(text) != length {
		return false
	}

	for i := range len(text) {
		char := text[i]
		if char >= '0' && char <= '9' || char >= 'a' && char <= 'f' {
			continue
		}

		return false
	}

	return true
}
