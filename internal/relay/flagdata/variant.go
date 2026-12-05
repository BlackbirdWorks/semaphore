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
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// builtObj is a document object with its bytes.
type builtObj struct {
	obj      flagspec.Object
	body     []byte
	flagKeys []string
	flags    int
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

// checked is what the validation said of one flag file or segments file.
type checked struct {
	err error
	// passed holds the flags of a flag file that passed the checks, with the steps of the check of each, so that the next
	// version of the file does not check the flags whose text did not change.
	passed map[flagID]int
	// tree is the tree that the validation read from a YAML flag file that passed, as the text gave it: the builder
	// reads it and does not parse the file again. [checked.takeTree] hands it over once.
	tree     *flagspec.FlagsTree
	flagKeys []string
	flags    int
}

// takeTree gives the tree of the file, once: the check is kept for the content, the tree is not.
func (c *checked) takeTree() *flagspec.FlagsTree {
	tree := c.tree
	c.tree = nil

	return tree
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

// flagID names the text of one flag of a flag file: the key and the digest of the YAML nodes of its value. Two flags
// with the same key and digest pass or fail every check of the file in the same way, whatever the text around them.
type flagID struct {
	name   string
	digest [sha256.Size]byte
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
// refuses). The checks rewrite its time nodes, so it is given back as the text gave it, whatever the answer is:
// whoever builds the flags from the file reads it and parses nothing.
func validateFlagsOnce(body []byte, format string, prior map[flagID]int) (*checked, *flagspec.FlagsTree) {
	tree := treeOf(body, format)
	if tree == nil {
		return nil, nil
	}

	entries, plain := tree.Entries()
	if !plain || !tree.Single() {
		return nil, tree
	}

	// the strict read of the checks rewrites time nodes of the tree
	defer tree.Restore()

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

	if len(fresh) > 0 {
		steps, checked := checkFresh(tree, fresh)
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

	return &checked{flags: len(entries), flagKeys: names, passed: passed}, tree
}

// treeOf reads a YAML flag file that is not JSON text into a tree: nil for any other file, and for a text that the
// decoder refuses.
func treeOf(body []byte, format string) *flagspec.FlagsTree {
	switch strings.ToLower(format) {
	case "", flagspec.FormatYAML, "yml":
	default:
		return nil
	}

	if jsonkit.Valid(body) {
		return nil
	}

	tree, err := flagspec.ParseFlagsTree(body)
	if err != nil {
		return nil
	}

	return tree
}

// checkFresh runs the checks of the flags of a tree that were not checked before, and gives the steps of each. ok is
// false when any of them refuses: the answer, with its text, is the one of the readers of the whole file.
func checkFresh(tree *flagspec.FlagsTree, fresh []flagspec.FlagEntry) ([]int, bool) {
	// the decode of the flag check reads the nodes as the text is: the strict read rewrites time nodes, so it comes
	// second
	decoded, err := flagcheck.DecodeTree(tree, fresh)
	if err != nil {
		return nil, false
	}

	_, steps, err := tree.ReadEntries(fresh)
	if err != nil || decoded.Check() != nil {
		return nil, false
	}

	return steps, true
}

// stepsMargin is added to the steps of the flags before they are held against the limit of the whole file: a file
// that is that near the limit is read by the readers of the whole file.
const stepsMargin = 16

// validateFileFully is the validation of a flag or segments file by its readers, each reading the text:
// [flagspec.ValidateObject] and, for a flag file, [flagcheck.Check]. A YAML or JSON flag file is read by
// [flagspec.UnmarshalFlagsTree] once, for its flags, its validation and its keys.
func validateFileFully(file *flagsource.File, format string) *checked {
	kind := string(file.Kind)

	if kind == flagspec.KindFlags && format != flagspec.FormatTOML {
		return validateFlagsFully(file.Bytes, format)
	}

	probe := &flagspec.Object{Kind: kind, Format: format}

	_, _, err := flagspec.ValidateObject(probe, file.Bytes)
	if err != nil {
		return &checked{err: redact(err)}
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
		return &checked{err: redact(err)}
	}

	return &checked{flags: len(flags), flagKeys: slices.Sorted(maps.Keys(flags)), tree: tree}
}

// redact turns the error of a decoder or of a validation into text that holds no value and no name from the object:
// its class, and the line when the decoder gives one.
func redact(err error) error {
	if decode, ok := errors.AsType[*flagspec.DecodeError](err); ok {
		if decode.Line > 0 {
			return problemf("the object is not a valid document: decode error at line %d", decode.Line)
		}

		return problemf("the object is not a valid document: decode error")
	}

	if valid, ok := errors.AsType[*flagspec.ValidationError](err); ok {
		first := ""
		if len(valid.Problems) > 0 {
			first = ", first problem: " + string(valid.Problems[0].Code)
		}

		return problemf("the object is not valid: %d problems%s", len(valid.Problems), first)
	}

	if checkErr, ok := errors.AsType[*flagcheck.Error](err); ok {
		return problemf(
			"the object is not valid: %d flags do not pass the flag check",
			len(checkErr.Problems),
		)
	}

	return problemf("the object is not valid")
}

// claimsOf reads what a flag set file claims from its own bytes: the name, the API keys. A file that does not decode,
// or whose name is not usable, claims nothing and is a problem of that file.
func claimsOf(ref flagsource.Ref, body []byte) (*flagsource.SetFile, *setClaims, error) {
	file, err := flagsource.DecodeSetFile(body)
	if err != nil {
		return nil, nil, fmt.Errorf("%w", err)
	}

	name := cmp.Or(file.Name, strings.TrimSuffix(path.Base(ref.Key), path.Ext(ref.Key)))
	if !nameRE.MatchString(name) {
		return nil, nil, problemf("the flag set name %s does not match ^[a-z][a-z0-9-]{0,62}$", shown(name))
	}

	if name == flagsource.DefaultFlagSetName && ref != flagsource.BootstrapRef() {
		return nil, nil, problemf("the flag set name %q is the one of the flags section of the bootstrap file",
			flagsource.DefaultFlagSetName)
	}

	return file, &setClaims{name: name, keys: slices.Clone(file.APIKeys)}, nil
}

// variantOf builds what the content of a Set event would serve, and validates it as the relay always did.
// The error says
// why the flag set file is not usable, never a value.
func (c *Consumer) variantOf(event *flagsource.Event, file *flagsource.SetFile, name string) (*variant, error) {
	vari := &variant{name: name, keys: slices.Clone(file.APIKeys)}
	set := flagspec.FlagSet{Name: name, APIKeys: slices.Clone(file.APIKeys)}

	for i := range event.Files {
		item := &event.Files[i]

		format, ok := flagsource.FormatOf(item.Ref.Key, string(item.Kind))
		if !ok {
			return nil, problemf(
				"%s %s: the extension of the key is not usable",
				item.Kind,
				flagsource.Label(item.Ref.String()),
			)
		}

		sum := flagspec.ChecksumOf(item.Bytes)

		got := c.check(item, format, sum)
		if got.err != nil {
			return nil, fmt.Errorf("%s %s: %w", item.Kind, flagsource.Label(item.Ref.String()), got.err)
		}

		// the check is kept for the content; its tree goes with the object that this file becomes
		tree := got.takeTree()

		into := &set.Sources
		if item.Kind == flagsource.FileSegments {
			into = &set.SegmentSources
		}

		objName := objectName(string(item.Kind), item.Ref.Connection, item.Ref.Key, sum.Value)
		if slices.Contains(*into, objName) {
			continue
		}

		*into = append(*into, objName)

		c.hold(objName, tree, len(item.Bytes))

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
			body: item.Bytes, flags: got.flags, flagKeys: got.flagKeys,
		})
	}

	return c.finish(vari, &set, event.Set, newest(event))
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
	id := setObjectName(origin.String())
	key := "flagsets/" + strings.TrimPrefix(id, "s-") + ".yaml"
	vari.objs = append(vari.objs, builtObj{
		obj: flagspec.Object{
			// the connection of the flag set file, saved in the cache record so that a restart knows which place holds it
			Name: id, Kind: flagspec.KindFlagSets, Connection: origin.Connection, Key: key,
			Format: flagspec.FormatYAML, Checksum: sum, Size: int64(len(body)), Modified: timePtr(modified),
		},
		body: body,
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
func problemf(format string, args ...any) error {
	return fmt.Errorf("%w", flagsource.Problemf(format, args...))
}

// newest is the latest modification time that the store reported for the flag set file and the files it names: the
// date of the flag set. Zero when the store reported none.
func newest(event *flagsource.Event) time.Time {
	latest := event.Modified

	for i := range event.Files {
		if event.Files[i].Modified.After(latest) {
			latest = event.Files[i].Modified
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
