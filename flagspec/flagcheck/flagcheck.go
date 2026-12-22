// Package flagcheck validates the bytes of a flag object with the engine of the relay: the same decoder and the
// same validity checks of each flag that the relay applies when it loads a flag file.
//
// The check is what the relay would do, so a flag that passes here is not dropped at load time. Besides the
// structural rules of flagspec.ValidateFlags it compiles the targeting queries, checks the percentages,
// the variations and the rollouts, as the engine does.
//
// It does not report a name that a file writes twice: the relay still loads such a file (a JSON file keeps the last
// definition, as GO Feature Flag does) and only "semaphore-cli lint" and the validate endpoint report it, see
// [flagfile.DuplicateNames]. A YAML or TOML file that repeats a name does not decode, and is refused here.
//
// The package imports the engine, which is heavy. It is separate from flagspec on purpose: a program that
// only needs the document format does not pull it in.
package flagcheck

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// maxKey is the longest flag key, in characters, that a message repeats.
const maxKey = 80

// maxPath is the longest field path, in characters, that a message repeats.
const maxPath = 200

// maxMessage is the longest message, in characters, that a TOML date failure repeats.
const maxMessage = 400

// The messages of this package are made of facts that do not depend on the content of the file: the key of a flag,
// the line and column the decoder gives, the kind of value found and the type expected, and the category of the
// engine's validation. They never repeat free text of the decoder or of the engine, which can quote a scalar (an API
// key, a variation value) or a targeting query. The original error is always reachable with errors.Unwrap (the decode
// failure) or FlagProblem.Err (the engine's reason): it may quote the file, so it must not be logged where an API key
// matters.

// ErrInvalid is matched (errors.Is) by every *Error, and by the failure to decode the file.
var ErrInvalid = errors.New("flagcheck: invalid flag file")

var (
	yamlDateFailure = regexp.MustCompile(
		`(?m)^\s*(?:flag "(?:[^"\\]|\\.)*": )?line \d+: ` + regexp.QuoteMeta(flagspec.ErrNotADate.Error()),
	)
	tomlFlagLabel = regexp.MustCompile(`^flag "(?:[^"\\]|\\.)*": `)
	yamlLine      = regexp.MustCompile(`^line (\d+):`)
	yamlSyntax    = regexp.MustCompile(`yaml: line (\d+):`)
	yamlTypeOf    = regexp.MustCompile(`^line (\d+): cannot unmarshal (!!\w+) `)
	goTypeName    = regexp.MustCompile(`^[\w.*\[\]]+$`)
)

// FlagProblem is one flag that the engine rejects.
type FlagProblem struct {
	// Err is the reason given by the engine, as it is: it may quote the file (a query, a value), so do not log it
	// where an API key matters. Error() of the *Error does not carry that text.
	Err error
	// Flag is the key of the flag.
	Flag string
}

// Error lists the flags that the engine rejects, sorted by flag key.
type Error struct {
	Problems []FlagProblem
}

// Decoded is a flag file decoded with the loader of the relay, from a tree that was read once, and not yet checked.
type Decoded struct{ flags map[string]dto.DTO }

// decodeError is a failure to decode the file. Its text has the position and the kind of the failure only; Unwrap
// gives the decoder's error, which can quote the file.
type decodeError struct {
	err    error
	format string
	body   []byte
}

// joinedError is an error that wraps several errors, as the one of [errors.Join] does.
type joinedError interface {
	error
	Unwrap() []error
}

// Message is the text for one problem: "flag <key>: <category>". It is safe to print and to log: the key, and the
// category of the engine's reason, never the text of the engine (see Err).
func (p FlagProblem) Message() string {
	return fmt.Sprintf("flag %s: %s", safeKey(p.Flag), category(p.Err))
}

// Error implements error. For each flag it gives the key (a name the operator wrote; made single-line and cut) and
// the category of the engine's reason, never the text of the engine.
func (e *Error) Error() string {
	parts := make([]string, 0, len(e.Problems))
	for i := range e.Problems {
		parts = append(parts, e.Problems[i].Message())
	}

	return strings.Join(parts, "; ")
}

// Is reports a match with ErrInvalid.
func (*Error) Is(target error) bool { return target == ErrInvalid }

// Check decodes a flag file in the given format ("yaml", "json" or "toml") with the loader of the relay and
// validates every flag. It returns nil, an error that matches ErrInvalid and wraps the decoding failure, or an
// *Error.
func Check(body []byte, format string) error {
	flags, err := dto.ConvertToFlagStruct(body, format)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, &decodeError{err: err, format: strings.ToLower(format), body: body})
	}

	if strings.EqualFold(format, "toml") {
		err = CheckTOMLKeys(body)
		if err != nil {
			return err
		}
	}

	return problemsOf(flags)
}

// DecodeTree decodes the flags of a tree, as [Check] decodes the file, a chunk of flags at a time (see
// [flagspec.FlagsTree.DecodeEntries]): the time grows with the number of flags. entries are the ones that
// [flagspec.FlagsTree.Entries] listed. The error is not meant to be shown: a caller that needs the text of the
// refusal calls [Check]. Call it before any other read of the tree that rewrites its nodes.
func DecodeTree(tree *flagspec.FlagsTree, entries []flagspec.FlagEntry) (*Decoded, error) {
	if tree.IsJSON() {
		if len(entries) == 0 {
			return &Decoded{flags: map[string]dto.DTO{}}, nil
		}

		flags, err := dto.ConvertToFlagStruct(flagspec.EncodeJSONEntries(entries), flagspec.FormatJSON)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
		}

		return &Decoded{flags: flags}, nil
	}

	flags := make(map[string]dto.DTO, len(entries))

	err := tree.DecodeEntries(entries, &flags)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}

	return &Decoded{flags: flags}, nil
}

// Flags gives the decoded flags by key, for a reader that builds from them and does not decode the same nodes again.
// They are the plain result of the decode: [Decoded.Check] validates copies of the rules (the validation writes the
// compiled query and the hash of each rule into the rules it is given, bound to a service of its own), so no state of
// the validation reaches a flag that a caller builds from these. The caller owns them as it takes them.
func (d *Decoded) Flags() map[string]dto.DTO { return d.flags }

// Check validates every flag as [Check] does after its decode: nil, or an *Error. It does not change the flags.
func (d *Decoded) Check() error { return problemsOf(rulesCopied(d.flags)) }

// rulesCopied gives flags whose rules are copies. The validation of a flag converts a shallow copy of its DTO and
// writes what it derives (Rule.Resolved) into the rules that the copy shares, so it is given copies.
func rulesCopied(flags map[string]dto.DTO) map[string]dto.DTO {
	out := make(map[string]dto.DTO, len(flags))

	for name, def := range flags {
		if def.Rules != nil {
			rules := slices.Clone(*def.Rules)
			def.Rules = &rules
		}

		if def.DefaultRule != nil {
			rule := *def.DefaultRule
			def.DefaultRule = &rule
		}

		if def.Scheduled != nil {
			def.Scheduled = stepsCopied(*def.Scheduled)
		}

		out[name] = def
	}

	return out
}

// stepsCopied gives scheduled steps whose rules are copies, as [rulesCopied] does for the rules of the flag itself.
func stepsCopied(steps []flagdef.ScheduledStep) *[]flagdef.ScheduledStep {
	out := slices.Clone(steps)

	for i := range out {
		if out[i].Rules != nil {
			rules := slices.Clone(*out[i].Rules)
			out[i].Rules = &rules
		}

		if out[i].DefaultRule != nil {
			rule := *out[i].DefaultRule
			out[i].DefaultRule = &rule
		}
	}

	return &out
}

// problemsOf validates every flag with the engine and gathers what it rejects.
func problemsOf(flags map[string]dto.DTO) error {
	flagErrors := flagfile.ValidateFlags(flags)
	if len(flagErrors) == 0 {
		return nil
	}

	out := &Error{Problems: make([]FlagProblem, 0, len(flagErrors))}
	for i := range flagErrors {
		out.Problems = append(out.Problems, FlagProblem{Flag: flagErrors[i].Flag, Err: flagErrors[i].Err})
	}

	return out
}

// safeKey makes a flag key fit for a message: one line, control characters gone, at most maxKey characters.
func safeKey(key string) string {
	return stringsx.TruncateRunes(safeText(key), maxKey)
}

// safeText makes text fit for a message: one line, control characters gone.
func safeText(key string) string {
	return strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}

		return r
	}, key)), " ")
}

func (d *decodeError) Unwrap() error { return d.err }

func (d *decodeError) Error() string {
	if d.isDateError() {
		return "decoding the flags: " + d.dateFacts()
	}

	return "decoding the flags: " + decodeFacts(d.format, d.err)
}

// isDateError tells a date that the decoder does not read from any other failure. TOML and JSON keep the error, so
// its kind is tested; a YAML decode keeps only the text of each failure, which starts with the line and the text of
// [flagspec.ErrNotADate] for a date (the flag label and the text of a value never count).
func (d *decodeError) isDateError() bool {
	if errors.Is(d.err, flagspec.ErrNotADate) {
		return true
	}

	return yamlDateFailure.MatchString(d.err.Error())
}

// dateFacts says which date of which flag is not read, and which forms are. The file is read again by the strict
// reader of the flagspec package, which knows the path of the field (the key of the flag, then field names and
// indexes: never a value); TOML has no such reader, so the decoder's own key and position are given.
func (d *decodeError) dateFacts() string {
	if d.format == "toml" {
		// the flag, as the loader names it, and the forms: the text of the date is not repeated here
		inner := errors.Unwrap(d.err)
		if inner == nil {
			inner = d.err
		}

		flag := tomlFlagLabel.FindString(inner.Error())

		flag = strings.TrimSuffix(stringsx.TruncateRunes(safeText(flag), maxMessage), ":")
		if flag == "" {
			return flagspec.DateForms
		}

		return flag + ": " + flagspec.DateForms
	}

	_, _, err := flagspec.UnmarshalFlags(d.body, d.format)

	decode, ok := errors.AsType[*flagspec.DecodeError](err)
	if ok && decode.Reason != "" && decode.Path != "" {
		where := ""
		if decode.Line > 0 {
			where = fmt.Sprintf(" (line %d)", decode.Line)
		}

		return stringsx.TruncateRunes(safeText(decode.Path), maxPath) + ": " + decode.Reason + where
	}

	return decodeFacts(d.format, d.err) + ": " + flagspec.DateForms
}

// jsonKindName names the kind of the JSON value that a decoder could not read.
func jsonKindName(kind jsontext.Kind) string {
	name := "value"

	switch kind {
	case jsontext.KindString:
		name = "string"
	case jsontext.KindNumber:
		name = "number"
	case jsontext.KindBeginArray:
		name = "array"
	case jsontext.KindBeginObject:
		name = "object"
	case jsontext.KindTrue, jsontext.KindFalse:
		name = "bool"
	case jsontext.KindNull:
		name = "null"
	case jsontext.KindInvalid, jsontext.KindEndObject, jsontext.KindEndArray:
	}

	return name
}

// jsonField is the path of a field as a dotted name ("f.variations.w"), from the JSON pointer of the failure.
func jsonField(pointer jsontext.Pointer) string {
	var path []string

	for token := range pointer.Tokens() {
		path = append(path, token)
	}

	return strings.Join(path, ".")
}

// decodeFacts says where and what kind of failure it is, from the position and the types the decoders report.
func decodeFacts(format string, err error) string {
	switch format {
	case "json":
		return jsonFacts(err)
	case "toml":
		if decodeErr, ok := errors.AsType[*toml.DecodeError](err); ok {
			row, column := decodeErr.Position()

			return fmt.Sprintf("invalid TOML at line %d, column %d", row, column)
		}

		return "invalid TOML"
	default:
		return yamlFacts(err)
	}
}

func jsonFacts(err error) string {
	if syntax, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		return fmt.Sprintf("invalid JSON at byte %d", syntax.ByteOffset)
	}

	if typed, ok := errors.AsType[*json.SemanticError](err); ok {
		kind := jsonKindName(typed.JSONKind)

		return fmt.Sprintf("invalid JSON at byte %d: a %s where %s is expected (field %s)",
			typed.ByteOffset, kind, typed.GoType, safeKey(jsonField(typed.JSONPointer)))
	}

	return "invalid JSON"
}

func yamlFacts(err error) string {
	if typed, ok := errors.AsType[*yaml.TypeError](err); ok {
		facts := make([]string, 0, len(typed.Errors))

		for _, msg := range typed.Errors {
			facts = append(facts, yamlTypeFact(msg))
		}

		return strings.Join(facts, "; ")
	}

	if match := yamlSyntax.FindStringSubmatch(err.Error()); match != nil {
		return "invalid YAML at line " + match[1]
	}

	return "invalid YAML"
}

// yamlTypeFact reduces one message of a yaml.TypeError ("line 2: cannot unmarshal !!str `abc...` into dto.DTO") to
// its line, the kind found and the type expected. The part between the kind and the type is the start of the value:
// it is dropped, and the type is taken after the last " into " (the value is cut to a few characters, and the type
// follows it).
func yamlTypeFact(msg string) string {
	msg = withoutFlagLabel(msg)

	match := yamlTypeOf.FindStringSubmatch(msg)
	if match == nil {
		if line := yamlLine.FindStringSubmatch(msg); line != nil {
			return "invalid YAML value at line " + line[1]
		}

		return "invalid YAML value"
	}

	_, goType, found := strings.CutLast(msg, " into ")
	if !found || !goTypeName.MatchString(goType) {
		return fmt.Sprintf("line %s: cannot unmarshal a %s", match[1], match[2])
	}

	return fmt.Sprintf("line %s: cannot unmarshal a %s into %s", match[1], match[2], goType)
}

// withoutFlagLabel is the message of a yaml.TypeError without the label `flag "key": ` that the decoder of the flags
// puts before a message of one flag: the key is written by the author of the file, and the facts here name no key.
func withoutFlagLabel(msg string) string {
	rest, found := strings.CutPrefix(msg, "flag ")
	if !found {
		return msg
	}

	quoted, err := strconv.QuotedPrefix(rest)
	if err != nil {
		return msg
	}

	return strings.TrimPrefix(rest[len(quoted):], ": ")
}

// categories are the fixed phrases of the validation of the engine. A category is a phrase of this list found in the
// engine's message; nothing else of that message is repeated, because the rest can quote a query or a value.
func categories() []string {
	return []string{
		"validating the flag",
		"no default targeting for the flag",
		"nil value for variation",
		"all variations should have the same type",
		"no variation available",
		"missing default rule",
		"duplicated rule name",
		"invalid bucketing key",
		"impossible to return value",
		"invalid percentages: should not be empty",
		"invalid percentages: should not be equal to 0",
		"invalid percentages: the sum",
		"invalid percentage: variation",
		"invalid percentage",
		"invalid progressive rollout, initial percentage should be lower than end percentage",
		"invalid progressive rollout, initial and end steps are required",
		"invalid progressive rollout, end variation",
		"invalid progressive rollout, initial variation",
		"invalid variation",
		"each targeting should have a query",
		"invalid jsonlogic query",
		"invalid query",
		"parsing the query",
	}
}

// category names what the engine rejects. It walks the chain of wrapped errors, outermost first, and for each layer
// takes the fixed phrase that is the PREFIX of that layer's own message (the longest one, at most one per layer): the
// part after it is the wrapped error or a quoted value, and is never searched. A phrase that repeats the one before it
// (a sentinel wrapped by a layer with the same prefix) is named once. A chain with none of them is "rejected by the
// engine".
func category(err error) string {
	var out []string

	walk(err, func(layer string) {
		phrase := prefixPhrase(layer)
		if phrase != "" && (len(out) == 0 || out[len(out)-1] != phrase) {
			out = append(out, phrase)
		}
	})

	if len(out) == 0 {
		return "rejected by the engine"
	}

	text := strings.Join(out, ": ")

	// the error of a query over a limit names the limit and the measured value and never quotes the query:
	// it is the one reason of the engine that is repeated, because the user needs it to shorten the query
	if limit, ok := errors.AsType[*parser.LimitError](err); ok {
		text += ": " + limit.Error()
	}

	return text
}

// walk calls visit with the message of err and then of every error it wraps, depth first, in order.
func walk(err error, visit func(layer string)) {
	if err == nil {
		return
	}

	visit(err.Error())

	// errors.Unwrap answers for a wrapper of one error and is nil for a joined error and for a leaf, so for the
	// joined error the first match of AsType is the error itself
	single := errors.Unwrap(err)
	if single != nil {
		walk(single, visit)

		return
	}

	joined, ok := errors.AsType[joinedError](err)
	if !ok {
		return
	}

	for _, inner := range joined.Unwrap() {
		walk(inner, visit)
	}
}

// prefixPhrase returns the longest fixed phrase that the message starts with, followed by the end of the message or by
// a character that is not a letter or a digit, or "".
func prefixPhrase(message string) string {
	best := ""

	for _, phrase := range categories() {
		if len(phrase) <= len(best) || !strings.HasPrefix(message, phrase) {
			continue
		}

		rest := message[len(phrase):]
		if rest != "" {
			if r, _ := utf8.DecodeRuneInString(rest); unicode.IsLetter(r) || unicode.IsDigit(r) {
				continue
			}
		}

		best = phrase
	}

	return best
}
