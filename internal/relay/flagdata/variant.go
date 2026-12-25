package flagdata

import (
	"cmp"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

// stepsMargin is added to the steps of the flags before they are held against the limit of the whole file: a file
// that is that near the limit is read by the readers of the whole file.
const stepsMargin = 16

const (
	maxNamedFlags        = 3
	maxFlagName          = 80
	maxRedactPath        = 200
	timestampExpectation = "expected a timestamp:"
)

// builtObj is a document object with its bytes.
type builtObj struct {
	obj            flagspec.Object
	publicChecksum flagspec.Checksum
	body           []byte
	flagKeys       []string
	publicSize     int64
	flags          int
	// underKeys tells that the bytes were read for a flag set that had API keys: a flag set without keys never takes
	// them from anything held. It is set where the content is read ([Consumer.add]) or restored.
	underKeys bool
}

// heldFile is the last good content of one file, with the keys it was read under (see [builtObj.underKeys]).
type heldFile struct {
	file      flagsource.File
	underKeys bool
}

// typedProblemError pairs a problem error with a specific [ProblemKind].
type typedProblemError struct {
	err  error
	kind ProblemKind
}

// variant is one version of a flag set: what a generation serves for one flag set file.
type variant struct {
	doc  *flagspec.FlagSetFile
	name string
	// keys are the API keys; flagKeys are the flag keys the flag set defines, filled for a public flag set only.
	keys     []string
	flagKeys []string
	objs     []builtObj
	// stub tells that the version holds the claims of a flag set file that was read and has nothing to serve: it is
	// never built into a generation.
	stub bool
}

// setClaims are the claims that a flag set file makes by its own content: its name and its API keys. A flag set with
// no API key is public.
type setClaims struct {
	name string
	keys []string
}

type servedFile struct {
	file      *flagsource.File
	got       *checked
	format    string
	sum       flagspec.Checksum
	underKeys bool
}

// checked is what the validation said of one flag file or segments file.
type checked struct {
	err error
	// passed holds the flags of a flag file that passed the checks, with the steps of the check of each, so that the next
	// version of the file does not check the flags whose text did not change.
	passed map[flagID]int
	// tree is the tree that the validation read from a YAML flag file that passed, as the text gave it: the builder
	// reads it and does not parse the file again. [checked.takeTree] hands it over once.
	tree *flagspec.FlagsTree
	// decoded holds the flags that the check decoded from tree, by key; they go with the tree to the builder, which
	// does not decode them again. [checked.takeTree] hands them over once.
	decoded  *flagruntime.DecodedFlags
	flagKeys []string
	flags    int
}

// flagID names the text of one flag of a flag file: the key and the digest of the YAML nodes of its value. Two flags
// with the same key and digest pass or fail every check of the file in the same way, whatever the text around them.
type flagID struct {
	name   string
	digest [sha256.Size]byte
}

// slot is one place among the files that a flag set file names: the content to serve there, and what is wrong with it.
type slot struct {
	file    *flagsource.File
	problem *Problem
}

func (b *builtObj) publicObject() flagspec.Object {
	obj := b.obj
	if b.publicChecksum.Value != "" {
		obj.Checksum = b.publicChecksum
		obj.Size = b.publicSize
	}

	return obj
}

// takeTree gives the tree of the file and the flags that the check decoded from it, once: the check is kept for the
// content, the tree and the decode are not.
func (c *checked) takeTree() (*flagspec.FlagsTree, *flagruntime.DecodedFlags) {
	tree, decoded := c.tree, c.decoded
	c.tree, c.decoded = nil, nil

	return tree, decoded
}

// shown is a text of a flag set file as an error may repeat it.
func shown(text string) string { return flagsource.Shown(text) }

// check validates one flag or segments file as the relay always did, and keeps the answer for the content: the same
// bytes are validated once however many flag set files name them.
func (c *Consumer) check(file *flagsource.File, format string, sum flagspec.Checksum) *checked {
	key := string(file.Kind) + "\x00" + format + "\x00" + sum.Value
	c.used[key] = struct{}{}

	if got, ok := c.checks[key]; ok {
		return got
	}

	// the flags of this very file that passed at the last read are not checked again; the answer is kept while a flag
	// set serves the file (see [Consumer.prunePassed]), and goes with it
	where := passedKey(file.Kind, file.Ref)

	got := validateFile(file, format, c.passed[where])
	c.checks[key] = got

	if got.passed != nil {
		c.passed[where] = got.passed
	}

	return got
}

// passedKey names a flag file for the table of the flags that passed.
func passedKey(kind flagsource.FileKind, file flagsource.Ref) string {
	return string(kind) + "\x00" + file.String()
}

// validateObject is [flagspec.ValidateObject], but for a segments file that defines a name again: the relay loads the
// first definition and skips the later one (see [flagspec.ValidateSegmentsFirstWins]), so the file is not refused.
func validateObject(entry *flagspec.Object, body []byte) error {
	if entry.Kind != flagspec.KindSegments {
		_, _, err := flagspec.ValidateObject(entry, body)
		if err != nil {
			return fmt.Errorf("check: %w", err)
		}

		return nil
	}

	doc, _, err := flagspec.UnmarshalSegments(body)
	if err != nil {
		return fmt.Errorf("decode segments: %w", err)
	}

	_, _, err = flagspec.ValidateSegmentsFirstWins(doc)
	if err != nil {
		return fmt.Errorf("validate segments: %w", err)
	}

	return nil
}

// validateFile runs what the relay runs on one flag or segments document. The error it keeps says what is wrong
// and where, never a value: a flag set file can name any object the relay can read. prior is what the validation of
// the same file at an earlier read kept (see [validateFlagsOnce]).
func validateFile(file *flagsource.File, format string, prior map[flagID]int) *checked {
	var tree *flagspec.FlagsTree

	if file.Kind == flagsource.FileFlags && format != flagspec.FormatTOML {
		var got *checked

		got, tree = validateFlagsOnce(file.Bytes, format, prior)
		if got != nil {
			got.tree = tree

			return got
		}
	}

	got := validateFileFully(file, format)
	if got.err == nil && tree != nil {
		// the file passed the readers of the whole file: the tree that was read for it is still the text as it was given
		got.tree = tree
	}

	return got
}

// validateFlagsOnce validates a YAML flag file that is a plain mapping from one read of the text: the strict read of
// the format package, the flag check of the engine and the list of the keys all use the same tree, and the decodes go
// a chunk of flags at a time. The three checks look at one flag at a time, so a flag whose key and digest passed in
// prior (the answer for the same file at an earlier read) is not checked again; the answer holds the flags that
// passed now, with the steps of their check, for the next read. It answers only when the file passes. Any other
// file (JSON text, a file that is not a plain mapping, a file that is refused, a file whose check is too long for the
// whole file limit) gives a nil answer, and [validateFileFully] gives the answer, with the error text.
//
// The tree is the one that was read, nil for a file that is not read as a tree (JSON text, a text that the decoder
// refuses), whatever the answer is: whoever builds the flags from the file reads it and parses nothing. The checks
// rewrite time nodes of it, which does not change what the builder decodes (see [flagspec.FlagsTree]).
func validateFlagsOnce(body []byte, format string, prior map[flagID]int) (*checked, *flagspec.FlagsTree) {
	tree := treeOf(body, format)
	if tree == nil {
		return nil, nil
	}

	if !tree.Single() {
		return nil, tree
	}

	entries, plain := tree.Entries()
	if !plain {
		return nil, tree
	}

	passed := make(map[flagID]int, len(entries))
	fresh := make([]flagspec.FlagEntry, 0, len(entries))
	total := 1 // the top level of the file

	for i := range entries {
		id := flagID{name: entries[i].Name, digest: entries[i].Digest}

		if steps, held := prior[id]; held {
			passed[id] = steps
			total += steps

			continue
		}

		fresh = append(fresh, entries[i])
	}

	var decoded map[string]dto.DTO

	if len(fresh) > 0 {
		var (
			steps   []int
			checked bool
		)

		steps, decoded, checked = checkFresh(tree, fresh)
		if !checked {
			return nil, tree
		}

		for i := range fresh {
			passed[flagID{name: fresh[i].Name, digest: fresh[i].Digest}] = steps[i]
			total += steps[i]
		}
	}

	// the margin is for what the whole file check counts besides the flags
	if flagspec.StepsExceeded(total + stepsMargin) {
		return nil, tree
	}

	names := make([]string, len(entries))
	for i := range entries {
		names[i] = entries[i].Name
	}

	return &checked{
		flags: len(entries), flagKeys: names, passed: passed, decoded: flagruntime.NewDecodedFlags(decoded),
	}, tree
}

// treeOf reads a YAML flag file that is not JSON text, or an explicit JSON flag file, into a tree: nil for any other
// file, for a non-plain JSON file, and for a text that the decoder refuses.
func treeOf(body []byte, format string) *flagspec.FlagsTree {
	switch strings.ToLower(format) {
	case "", flagspec.FormatYAML, "yml":
		if jsonkit.Valid(body) {
			return nil
		}
	case flagspec.FormatJSON:
		return jsonTreeOf(body)
	default:
		return nil
	}

	tree, err := flagspec.ParseFlagsTree(body)
	if err != nil {
		return nil
	}

	return tree
}

func jsonTreeOf(body []byte) *flagspec.FlagsTree {
	tree, err := flagspec.ParseJSONFlagsTree(body)
	if err != nil {
		return nil
	}

	if _, plain := tree.Entries(); !plain {
		return nil
	}

	return tree
}

// checkFresh runs the checks of the flags of a tree that were not checked before, and gives the steps of each and the
// flags as the engine loader decoded them, for the builder of the generation (see [flagruntime.DecodedFlags]). ok is
// false when any of them refuses: the answer, with its text, is the one of the readers of the whole file.
func checkFresh(tree *flagspec.FlagsTree, fresh []flagspec.FlagEntry) ([]int, map[string]dto.DTO, bool) {
	// the decode of the flag check reads the nodes as the text is: the strict read rewrites time nodes, so it comes
	// second
	decoded, err := flagcheck.DecodeTree(tree, fresh)
	if err != nil {
		return nil, nil, false
	}

	_, steps, err := tree.ReadEntries(fresh)
	if err != nil || decoded.Check() != nil {
		return nil, nil, false
	}

	return steps, decoded.Flags(), true
}

// validateFileFully is the validation of a flag or segments file by its readers, each reading the text:
// [flagspec.ValidateObject] and, for a flag file, [flagcheck.Check]. A YAML or JSON flag file is read by
// [flagspec.UnmarshalFlagsTree] once, for its flags, its validation and its keys.
func validateFileFully(file *flagsource.File, format string) *checked {
	kind := string(file.Kind)

	if kind == flagspec.KindFlags && format != flagspec.FormatTOML {
		return validateFlagsFully(file.Bytes, format)
	}

	probe := &flagspec.Object{Kind: kind, Format: format}

	err := validateObject(probe, file.Bytes)
	if err != nil {
		return &checked{err: redact(err, nil)}
	}

	if kind == flagspec.KindFlags && format == flagspec.FormatTOML {
		// the format package does not read TOML: the keys of the file are read here, for the pair that one field has
		err = flagcheck.CheckTOMLKeys(file.Bytes)
		if err != nil {
			return &checked{err: redact(err, nil)}
		}

		// the reader of the runtime: a file it cannot decode (an integer beyond int64) is named in the log, as a YAML
		// or JSON file is, and keeps its last good content. The decoder's text can hold a value, so it is not repeated.
		// the decode is handed to the builder: the file is decoded once for the check and the build
		var decoded map[string]dto.DTO

		decoded, err = dto.ConvertToFlagStruct(file.Bytes, format)
		if err != nil {
			return &checked{err: problemf("the object is not valid: the TOML text cannot be decoded as flags")}
		}

		return &checked{decoded: flagruntime.NewDecodedFlags(decoded)}
	}

	return &checked{}
}

// validateFlagsFully is [validateFileFully] for a YAML or JSON flag file. The text is read by the format package once:
// the flags it gives are validated and listed, and the tree of a JSON text goes to the builder with the answer.
func validateFlagsFully(body []byte, format string) *checked {
	flags, tree, err := flagspec.UnmarshalFlagsTree(body, format)
	if err == nil {
		err = flagspec.ValidateFlags(flags)
	}

	if err == nil {
		err = flagcheck.Check(body, format)
	}

	if err != nil {
		return &checked{err: redact(err, flags)}
	}

	return &checked{flags: len(flags), flagKeys: slices.Sorted(maps.Keys(flags)), tree: tree}
}

// redact turns the error of a decoder or of a validation into text that holds no value of the object: its class, the
// counts and codes of the problems, and the line when the decoder gives one. Three narrow exceptions carry no value:
//   - a TOML flag file with two keys of one field that differ only in case repeats the flag key and the spellings of
//     the field name (see [flagcheck.CaseVariantKeyError]);
//   - a date that the decoder could not read repeats the field path, line number and expected timestamp format;
//   - the keys of a YAML or JSON flag file whose entry has the shape of a flag (see [flagShaped]) are named, up to
//     [maxNamedFlags] of them, each on one line and cut at [maxFlagName] characters. The entries of the file that are
//     not shaped like a flag (a file that is not a flag file at all) are counted in the problems and never named.
//     read are the flags that the decoder read, nil when it read none.
//
// Nothing else from the object (no scalar value, targeting query, or API key) is named.
func redact(err error, read flagspec.Flags) error {
	if decode, ok := errors.AsType[*flagspec.DecodeError](err); ok {
		return redactDecode(decode)
	}

	if valid, ok := errors.AsType[*flagspec.ValidationError](err); ok {
		first := ""
		if len(valid.Problems) > 0 {
			first = ", first problem: " + string(valid.Problems[0].Code)
		}

		keys := make([]string, 0, len(valid.Problems))

		for i := range valid.Problems {
			if valid.Problems[i].Kind == flagspec.EntryFlag {
				keys = append(keys, valid.Problems[i].Name)
			}
		}

		return problemf(
			"the object is not valid: %d problems%s%s",
			len(valid.Problems),
			first,
			namedFlags(", in flags", keys, read),
		)
	}

	if keys, ok := errors.AsType[*flagcheck.CaseVariantKeyError](err); ok {
		// the flag and the spellings of the key are what the author wrote, and no value
		return problemf("the object is not valid: %s", keys.Error())
	}

	if checkErr, ok := errors.AsType[*flagcheck.Error](err); ok {
		keys := make([]string, len(checkErr.Problems))
		for i := range checkErr.Problems {
			keys[i] = checkErr.Problems[i].Flag
		}

		return problemf(
			"the object is not valid: %d flags do not pass the flag check%s",
			len(checkErr.Problems), namedFlags(":", keys, read),
		)
	}

	if errors.Is(err, flagcheck.ErrInvalid) {
		if errors.Is(err, flagspec.ErrNotADate) {
			return problemf(
				"the object is not valid: %s",
				strings.TrimPrefix(err.Error(), flagcheck.ErrInvalid.Error()+": "),
			)
		}
	}

	return problemf("the object is not valid")
}

// namedFlags is the text that names the flags of a refusal: the first few keys, each on one line and cut, and how many
// more there are, so that an operator knows which flags to look at. A key is named only when its own entry in read is
// shaped like a flag (see [flagShaped]): the keys of a file that is not a flag file (a configuration pointed at by
// mistake) are never named, they are only counted in the problems. Nothing is named when no key is. Repeated keys are
// named once, in the order of the refusal.
func namedFlags(lead string, keys []string, read flagspec.Flags) string {
	seen := make(map[string]struct{}, len(keys))
	named := make([]string, 0, maxNamedFlags)
	total := 0

	for _, key := range keys {
		if !flagShaped(read, key) {
			continue
		}

		if _, repeated := seen[key]; repeated {
			continue
		}

		seen[key] = struct{}{}
		total++

		if len(named) < maxNamedFlags {
			named = append(named, fmt.Sprintf("%q", stringsx.TruncateRunes(stringsx.SingleLine(key), maxFlagName)))
		}
	}

	if total == 0 {
		return ""
	}

	text := lead + " " + strings.Join(named, ", ")
	if total > len(named) {
		text += fmt.Sprintf(" and %d more", total-len(named))
	}

	return text
}

// flagShaped is whether the entry of key in read carries a field that every flag must have: the variations or the
// default rule (see [flagspec.ValidateFlags], which reports both as required). An entry of a file that is not a flag
// file has neither. A flag with a problem still has the field it was written with, so it is told from an entry that is
// no flag by the presence of the field, whatever its value.
func flagShaped(read flagspec.Flags, key string) bool {
	flag, ok := read[key]

	return ok && (flag.Variations != nil || flag.DefaultRule != nil)
}

func safePath(pathText string) string {
	return stringsx.TruncateRunes(stringsx.SingleLine(pathText), maxRedactPath)
}

func redactDecode(decode *flagspec.DecodeError) error {
	if pathText := safePath(decode.Path); pathText != "" && strings.HasPrefix(decode.Reason, timestampExpectation) {
		if decode.Line > 0 {
			return problemf(
				"the object is not a valid document: %s: %s at line %d",
				pathText, decode.Reason, decode.Line,
			)
		}

		return problemf("the object is not a valid document: %s: %s", pathText, decode.Reason)
	}

	if decode.Line > 0 {
		return problemf("the object is not a valid document: decode error at line %d", decode.Line)
	}

	return problemf("the object is not a valid document: decode error")
}

func (p *typedProblemError) Error() string { return p.err.Error() }
func (p *typedProblemError) Unwrap() error { return p.err }

// claimsOf reads what a flag set file claims from its own bytes: the name, the API keys. A file that does not decode,
// or whose name or API key settings are not usable, claims nothing and is a problem of that file.
func claimsOf(ref flagsource.Ref, body []byte) (*flagsource.SetFile, *setClaims, error) {
	file, err := flagsource.DecodeSetFile(body)
	if err != nil {
		kind := ProblemInvalid
		if errors.Is(err, flagsource.ErrInvalidAPIKeys) {
			kind = ProblemInvalidKeys
		}

		return nil, nil, &typedProblemError{err: problemf("%s", err), kind: kind}
	}

	name := cmp.Or(file.Name, strings.TrimSuffix(path.Base(ref.Key), path.Ext(ref.Key)))
	if !flagspec.ValidName(name) {
		return nil, nil, problemf(
			"the flag set name %s does not match "+flagspec.NamePattern,
			shown(name),
		)
	}

	if name == flagsource.DefaultFlagSetName && ref != flagsource.BootstrapRef() {
		return nil, nil, problemf(
			"the flag set name %q is the one of the flags section of the bootstrap file",
			flagsource.DefaultFlagSetName,
		)
	}

	keyErr := validateSetKeys(ref, file)
	if keyErr != nil {
		return nil, nil, keyErr
	}

	return file, &setClaims{name: name, keys: slices.Clone(file.APIKeys)}, nil
}

func validateSetKeys(ref flagsource.Ref, file *flagsource.SetFile) error {
	isBootstrap := ref == flagsource.BootstrapRef()

	for _, key := range file.APIKeys {
		if key == "" || (!isBootstrap && strings.TrimSpace(key) == "") {
			return &typedProblemError{
				err:  problemf("apiKeys must not contain an empty key"),
				kind: ProblemInvalidKeys,
			}
		}
	}

	if file.Public && len(file.APIKeys) > 0 {
		return &typedProblemError{
			err:  problemf("public: true cannot be combined with apiKeys"),
			kind: ProblemInvalidKeys,
		}
	}

	if !file.Public && len(file.APIKeys) == 0 && !isBootstrap {
		return &typedProblemError{
			err:  problemf("flag set has no API keys (add apiKeys or set public: true)"),
			kind: ProblemInvalidKeys,
		}
	}

	return nil
}

// goodKey names a file for the table of the last good content of a flag set file.
func goodKey(kind flagsource.FileKind, ref flagsource.Ref) string {
	return string(kind) + "\x00" + ref.String()
}

// fileProblem is the record of a file of a flag set file that is not served as it is now.
func fileProblem(
	unt *unit, kind flagsource.FileKind, ref flagsource.Ref, reason string, pk ProblemKind, kept bool,
) *Problem {
	return &Problem{
		File:   unt.label + " / " + string(kind) + " " + flagsource.Label(ref.String()),
		Reason: reason, Kind: pk, KeptPrevious: kept, child: true,
	}
}

// slotsOf lays out the files of an event in the order that the flag set file names them: the failed ones at their
// places, the readable ones in the others.
func slotsOf(event *flagsource.Event) []slot {
	slots := make([]slot, len(event.Files)+len(event.Failed))
	taken := make([]bool, len(slots))

	for i := range event.Failed {
		pos := min(max(event.Failed[i].Position, 0), len(slots)-1)
		for taken[pos] {
			pos = (pos + 1) % len(slots)
		}

		taken[pos] = true
		slots[pos].problem = &Problem{
			Reason: event.Failed[i].Detail, Kind: kindOfReason(event.Failed[i].Reason),
		}
		slots[pos].file = &flagsource.File{Ref: event.Failed[i].Ref, Kind: event.Failed[i].Kind}
	}

	next := 0

	for i := range event.Files {
		for taken[next] {
			next++
		}

		slots[next].file = &event.Files[i]
		taken[next] = true
	}

	return slots
}

// variantOf builds what the content of a Set event would serve, and validates it as the relay always did. A file that
// failed to read, or that is not valid, serves its last good content in its place; one that never loaded serves
// nothing, except a segments file that never loaded, which refuses the flag set (flags that name its segments would
// answer their default). A restored version seeds the last good content of each file (see [restoredGood]). The flag set
// file fails as a whole only when none of its files is readable and valid now. The error says why
// the flag set file is not usable, never a value.
func (c *Consumer) variantOf(
	unt *unit, event *flagsource.Event, file *flagsource.SetFile, name string,
) (*variant, error) {
	vari := &variant{name: name, keys: slices.Clone(file.APIKeys)}
	set := flagspec.FlagSet{Name: name, APIKeys: slices.Clone(file.APIKeys)}
	good := map[string]heldFile{}

	var (
		problems []Problem
		firstErr error
		used     []*flagsource.File
		fresh    int
		// noSegments tells that a segments file never loaded
		noSegments bool
	)

	slots := slotsOf(event)
	unt.forgetUnnamed(slots)

	for _, slt := range slots {
		served, prob := c.serve(unt, &slt, len(vari.keys) > 0)
		item := served.file

		if prob != nil {
			problems = append(problems, *prob)

			if firstErr == nil {
				firstErr = problemf("%s", firstReason(&slt, prob))
			}

			// a segments file that never loaded cannot be left out: flags that name its segments would evaluate to their
			// default for real users, so the flag set is not served until the file loads
			if item == nil && slt.file.Kind == flagsource.FileSegments {
				noSegments = true
			}
		} else {
			fresh++
		}

		if item == nil {
			continue
		}

		c.add(vari, &set, served)

		used = append(used, item)
		good[goodKey(item.Kind, item.Ref)] = heldFile{file: *item, underKeys: served.underKeys}
	}

	if noSegments {
		return nil, firstErr
	}

	// no file of the flag set file is readable and valid now: the flag set file is not usable, as a whole, and the
	// flag set serves its last good version
	if fresh == 0 && firstErr != nil {
		return nil, firstErr
	}

	out, err := c.finish(vari, &set, event.Set, newest(event, used))
	if err != nil {
		if firstErr != nil {
			// a file that does not serve is the likelier cause of a flag set that has nothing to serve
			return nil, firstErr
		}

		return nil, err
	}

	// the files become the last good content only when the generation that holds them is served (see [unit.pending])
	unt.pending, unt.fileProblems = good, problems

	return out, nil
}

// forgetUnnamed drops the last good content of the files that the flag set file does not name any more, whether or not
// the flag set can be built now: a file that leaves the definition leaves at once, and its old content never serves
// again.
func (u *unit) forgetUnnamed(slots []slot) {
	named := make(map[string]struct{}, len(slots))
	for i := range slots {
		named[goodKey(slots[i].file.Kind, slots[i].file.Ref)] = struct{}{}
	}

	for key := range u.good {
		if _, ok := named[key]; !ok {
			delete(u.good, key)
		}
	}
}

// firstReason words the problem of a file for the flag set file that fails as a whole: a problem that the source told
// already names the file.
func firstReason(slt *slot, prob *Problem) string {
	if slt.problem != nil {
		return prob.Reason
	}

	return string(slt.file.Kind) + " " + flagsource.Label(slt.file.Ref.String()) + ": " + prob.Reason
}

// serve picks the content to serve for one place: the fresh file when it reads and validates, else the last good
// content of the file, else nothing. The problem says what is wrong with the fresh file. keyed says that the flag set
// has API keys now: without them, content that was read under keys is not served. It is forgotten when the generation
// is built (see [unit.forgetKeyed]).
func (c *Consumer) serve(unt *unit, slt *slot, keyed bool) (servedFile, *Problem) {
	file := slt.file
	held := goodKey(file.Kind, file.Ref)
	last, hadGood := unt.good[held]

	fallback := func(reason string, kind ProblemKind) (servedFile, *Problem) {
		if hadGood && last.underKeys && !keyed {
			hadGood = false
		}

		prob := fileProblem(unt, file.Kind, file.Ref, reason, kind, hadGood)
		if hadGood {
			return servedFile{file: &last.file, underKeys: last.underKeys}, prob
		}

		return servedFile{}, prob
	}

	if slt.problem != nil {
		return fallback(slt.problem.Reason, slt.problem.Kind)
	}

	format, ok := flagsource.FormatOf(file.Ref.Key, string(file.Kind))
	if !ok {
		return fallback("the extension of the key is not usable", ProblemInvalid)
	}

	sum := flagspec.ChecksumOf(file.Bytes)

	got := c.check(file, format, sum)
	if got.err != nil {
		return fallback(got.err.Error(), ProblemInvalid)
	}

	return servedFile{file: file, format: format, sum: sum, got: got, underKeys: keyed}, nil
}

// add puts one file into the variant, reusing the format, checksum, and check result computed by serve when available.
func (c *Consumer) add(vari *variant, set *flagspec.FlagSet, served servedFile) {
	item, format, sum, got := served.file, served.format, served.sum, served.got
	if got == nil {
		format, _ = flagsource.FormatOf(item.Ref.Key, string(item.Kind))
		sum = flagspec.ChecksumOf(item.Bytes)
		got = c.check(item, format, sum)
	}

	// the check is kept for the content; its tree goes with the object that this file becomes
	tree, decoded := got.takeTree()

	into := &set.Sources
	if item.Kind == flagsource.FileSegments {
		into = &set.SegmentSources
	}

	objName := objectName(string(item.Kind), item.Ref.Connection, item.Ref.Key, sum.Value)
	if slices.Contains(*into, objName) {
		return
	}

	*into = append(*into, objName)

	c.hold(objName, tree, decoded, len(item.Bytes))

	vari.objs = append(vari.objs, builtObj{
		obj: flagspec.Object{
			Name:       objName,
			Kind:       string(item.Kind),
			Connection: item.Ref.Connection,
			Key:        item.Ref.Key,
			Format:     format,
			Checksum:   sum,
			Size:       int64(len(item.Bytes)),
			Modified:   timePtr(item.Modified),
		},
		body: item.Bytes, flags: got.flags, flagKeys: got.flagKeys, underKeys: served.underKeys,
	})
}

// readUnderKeys tells that some content of the version was read while its flag set had API keys.
func (v *variant) readUnderKeys() bool {
	return slices.ContainsFunc(v.objs, func(o builtObj) bool { return o.underKeys })
}

// finish adds the document of the flag set to the variant and validates the whole.
func (*Consumer) finish(
	vari *variant, set *flagspec.FlagSet, origin flagsource.Ref, modified time.Time,
) (*variant, error) {
	if len(vari.keys) == 0 {
		for i := range vari.objs {
			vari.flagKeys = append(vari.flagKeys, vari.objs[i].flagKeys...)
		}
	}

	vari.doc = &flagspec.FlagSetFile{
		APIVersion: flagspec.APIVersion, Kind: flagspec.DocumentKindFlagSet,
		FlagSets: []flagspec.FlagSet{*set},
	}

	body, err := flagspec.MarshalFlagSet(vari.doc)
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	sum := flagspec.ChecksumOf(body)

	publicSum, publicSize, err := flagruntime.PublicFlagSetDigest(vari.doc)
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	id := setObjectName(origin.String())
	key := "flagsets/" + strings.TrimPrefix(id, "s-") + ".yaml"
	vari.objs = append(vari.objs, builtObj{
		obj: flagspec.Object{
			// the connection of the flag set file, saved in the cache record so that a restart knows which place holds it
			Name: id, Kind: flagspec.KindFlagSets, Connection: origin.Connection, Key: key,
			Format: flagspec.FormatYAML, Checksum: sum, Size: int64(len(body)), Modified: timePtr(modified),
		},
		publicChecksum: publicSum,
		publicSize:     publicSize,
		body:           body,
	})

	err = flagspec.ValidateFlagSets([]*flagspec.FlagSetFile{vari.doc}, documentOf(vari.objs))
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	return vari, nil
}

func documentOf(objs []builtObj) *flagspec.Document {
	doc := &flagspec.Document{Objects: make([]flagspec.Object, len(objs))}
	for i := range objs {
		doc.Objects[i] = objs[i].obj
	}

	return doc
}

// problemf is a problem of the content of a flag set file, in the words of the change source.
func problemf(format string, args ...any) *flagsource.ProblemError {
	return flagsource.Problemf(format, args...)
}

// newest is the latest modification time that the store reported for the flag set file and the files it names: the
// date of the flag set. Zero when the store reported none.
func newest(event *flagsource.Event, used []*flagsource.File) time.Time {
	latest := event.Modified

	for _, item := range used {
		if item.Modified.After(latest) {
			latest = item.Modified
		}
	}

	return latest
}

// timePtr is the pointer a document object holds for a time: nil when there is none.
func timePtr(when time.Time) *time.Time {
	if when.IsZero() {
		return nil
	}

	return &when
}
