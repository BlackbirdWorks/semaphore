package flagspec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"slices"
	"sync/atomic"

	"gopkg.in/yaml.v3"
)

// decodeChunk is how many entries are decoded as one mapping. The YAML decoder compares every key of a mapping with
// every key after it, to find a duplicate: the time of a mapping of n keys grows with n squared (10,000 flags took
// 70% of a reload). The keys of the entries are different (see [FlagsTree.Entries]), so they are decoded a chunk at a
// time and the time grows with n.
const decodeChunk = 128

// FlagsTree is a YAML flag file that was read once into a node tree. The relay reads a flag file for two jobs, the
// flags themselves and the report of the unknown fields; the tree lets both use one parse, and lets a reader that
// holds the previous generation decode only the flags whose text changed (see [FlagsTree.Entries]).
//
// A tree is not safe for concurrent use: the check of an entry rewrites time nodes of that entry (a quoted time that is
// valid RFC 3339 becomes a timestamp node; only the times of a manifest have such a node, the dates of a flag are read
// as text when it is decoded). A reader that takes a tree over from an earlier one claims it with [FlagsTree.Take] and
// lets it go with [FlagsTree.Release].
type FlagsTree struct {
	doc      *yaml.Node
	jsonData []byte
	// second is why a second document could not be skipped: the unknown fields of such a file are not reported.
	second error
	// fields is what the checks of the flags learned of the flag type, shared by them.
	fields map[reflect.Type]map[string]reflect.Type
	// checked holds the format check of the entries that [FlagsTree.ReadEntries] read, by flag name, for
	// [FlagsTree.Checked].
	checked map[string]checkedEntry
	// stack is the path stack of the checks, kept between them.
	stack []pathElem
	// entries is the list of [FlagsTree.Entries], once listed is true.
	entries []FlagEntry
	// maxSteps is the step limit of the checks, zero for [DefaultMaxSteps].
	maxSteps int
	// taken is set by the first [FlagsTree.Take].
	taken  atomic.Bool
	isJSON bool
	listed bool
	plain  bool
}

// FlagEntry is one flag of a flag file whose top level is a plain mapping.
type FlagEntry struct {
	key   *yaml.Node
	value *yaml.Node
	// Name is the key of the flag.
	Name string
	raw  []byte
	// Digest is the SHA-256 of the value node tree: kind, style, tag, anchor and text of every node, in order. Two
	// flags with the same digest decode and check the same, whatever line they sit on and whatever the text around
	// them is. The anchor is in it because the check of a time reads it (an anchored time is refused).
	Digest [sha256.Size]byte
}

// checkedEntry is the check of one entry as [FlagsTree.ReadEntries] made it, with the digest of the text it checked.
type checkedEntry struct {
	check  FlagCheck
	digest [sha256.Size]byte
}

// FlagCheck is what the format check of one flag found.
type FlagCheck struct {
	// Unknown lists the unknown fields of the flag, as "flag.field" paths.
	Unknown []string
	// Steps is the work of the check, counted as the whole file check counts it.
	Steps int
}

// libraryError is an error of the YAML library that a reader reports as the engine parser does: its text is the text
// of the library, unchanged, and [errors.Is] and [errors.As] reach the library error (for example a [yaml.TypeError]).
type libraryError struct{ err error }

func (e *libraryError) Error() string { return e.err.Error() }

func (e *libraryError) Unwrap() error { return e.err }

// ParseFlagsTree reads the first YAML document of a flag file, as the engine parser does, and notes whether a second
// document follows. The caller has checked that the text is not JSON (that is read by another path). The error is the
// one of the YAML library, unchanged. An empty file gives an empty tree.
func ParseFlagsTree(data []byte, opts ...ReadOption) (*FlagsTree, error) {
	limit := readLimit(opts)

	dec := yaml.NewDecoder(bytes.NewReader(data))

	var doc yaml.Node

	err := guardYAML(func() error { return dec.Decode(&doc) })
	if errors.Is(err, io.EOF) {
		return &FlagsTree{maxSteps: limit}, nil
	}

	if err != nil {
		return nil, &libraryError{err: err}
	}

	tree := &FlagsTree{doc: &doc, maxSteps: limit}

	var extra yaml.Node

	err = guardYAML(func() error { return dec.Decode(&extra) })
	if !errors.Is(err, io.EOF) {
		tree.second = &DecodeError{Reason: "only one YAML document is allowed", Line: extra.Line}
	}

	return tree, nil
}

// Document is the node tree of the first YAML document, nil for an empty file or a JSON tree. The caller does not
// change it.
func (t *FlagsTree) Document() *yaml.Node { return t.doc }

// Single tells whether the file holds one document. A file with a second one reports no unknown fields.
func (t *FlagsTree) Single() bool { return t.second == nil }

// Decode decodes the whole file into out, as the engine parser does. An empty file leaves out as it is.
func (t *FlagsTree) Decode(out any) error {
	if t.isJSON {
		if len(t.jsonData) == 0 {
			return nil
		}

		root, err := jsonTree(t.jsonData)
		if err != nil {
			return err
		}

		err = guardYAML(func() error { return root.Decode(out) })
		if err != nil {
			return &libraryError{err: err}
		}

		return nil
	}

	if t.doc == nil {
		return nil
	}

	if flagsPtr, ok := out.(*Flags); ok && len(t.doc.Content) > 0 {
		if resolved := resolve(t.doc.Content[0]); resolved != nil &&
			resolved.Kind == yaml.MappingNode && !hasTopMerge(resolved) {
			*flagsPtr = make(Flags, len(resolved.Content)/keyPair)

			return decodeMappingChunks(resolved, flagsPtr)
		}
	}

	err := guardYAML(func() error { return t.doc.Decode(out) })
	if err != nil {
		return &libraryError{err: err}
	}

	return nil
}

// UnknownFields checks the whole file against the flag format and lists the unknown fields, as [UnmarshalFlags]
// does. Call it after every [FlagsTree.Decode]: the check rewrites time nodes.
func (t *FlagsTree) UnknownFields() (DecodeInfo, error) {
	if t.isJSON {
		_, info, err := UnmarshalFlags(t.jsonData, FormatJSON, WithMaxSteps(t.maxSteps))

		return info, err
	}

	if t.second != nil {
		return DecodeInfo{}, t.second
	}

	flags := Flags{}

	return decodeNode(t.doc, &flags, t.maxSteps)
}

// Entries lists the flags of a file whose top level is a plain mapping of string keys that are all different, with no
// merge key and no alias anywhere, sorted by name. ok is false for any other file: it is read as a whole. The list is
// made by the first call, before any check of the tree, and the next calls give the same list (the digests are taken
// over the text as it was read): a reader that takes the tree from an earlier one does not hash it again. The caller
// does not change the list.
func (t *FlagsTree) Entries() ([]FlagEntry, bool) {
	if !t.listed {
		t.entries, t.plain = t.listEntries()
		t.listed = true
	}

	return t.entries, t.plain
}

// appendNode writes the form of a node tree that its digest is taken over. Every field has a length or a kind in
// front of it, so two different trees never give the same bytes. ok is false when the tree holds an alias.
func appendNode(buf []byte, node *yaml.Node) ([]byte, bool) {
	if node.Kind == yaml.AliasNode {
		return buf, false
	}

	buf = binary.AppendUvarint(buf, uint64(node.Kind))
	buf = binary.AppendUvarint(buf, uint64(node.Style))
	buf = binary.AppendUvarint(buf, uint64(len(node.Tag)))
	buf = append(buf, node.Tag...)
	buf = binary.AppendUvarint(buf, uint64(len(node.Anchor)))
	buf = append(buf, node.Anchor...)
	buf = binary.AppendUvarint(buf, uint64(len(node.Value)))
	buf = append(buf, node.Value...)
	buf = binary.AppendUvarint(buf, uint64(len(node.Content)))

	for _, child := range node.Content {
		var plain bool

		buf, plain = appendNode(buf, child)
		if !plain {
			return buf, false
		}
	}

	return buf, true
}

// DecodeEntries decodes the given entries, and only them, into out, a pointer to a map from flag name to the value
// type. It reports what [FlagsTree.Decode] reports for the same flags, except that the position of an error is not
// meant to be shown: a caller that needs the message of the whole file decodes the whole file.
func (*FlagsTree) DecodeEntries(entries []FlagEntry, out any) error {
	if len(entries) > 0 && entries[0].key == nil {
		buf := EncodeJSONEntries(entries)

		root, err := jsonTree(buf)
		if err != nil {
			return err
		}

		return decodeMappingChunks(root, out)
	}

	content := make([]*yaml.Node, 0, keyPair*min(len(entries), decodeChunk))

	for start := 0; start < len(entries); start += decodeChunk {
		content = content[:0]

		for i := start; i < min(start+decodeChunk, len(entries)); i++ {
			content = append(content, entries[i].key, entries[i].value)
		}

		chunk := yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: content}

		err := guardYAML(func() error { return chunk.Decode(out) })
		if err != nil {
			return &libraryError{err: err}
		}
	}

	return nil
}

// ReadEntries reads the given entries of the file as [UnmarshalFlags] reads them as a part of the whole file, and
// validates them as [ValidateFlags] does: the strict check of the format, the decode and the validation of every flag.
// The flags are independent of each other in all three, so a reader that holds the answer for some flags of an earlier
// read passes the others only. It returns the flags and the steps of the check of each entry, counted as the whole
// file check counts them (see [StepsExceeded]). The entries are the ones that [FlagsTree.Entries] listed, so the keys
// are different and no merge key or alias is anywhere. The error is not meant to be shown: a reader that needs the
// text of the refusal reads the file by [UnmarshalFlags]. A file with a second document is refused. The check rewrites
// time nodes: call it after every other decode of the same entries.
func (t *FlagsTree) ReadEntries(entries []FlagEntry) (Flags, []int, error) {
	if t.isJSON {
		return t.readJSONEntries(entries)
	}

	if t.second != nil {
		return nil, nil, t.second
	}

	walk := walker{fields: t.fields, stack: t.stack[:0], limit: t.maxSteps}
	steps := make([]int, len(entries))
	checks := make([]FlagCheck, len(entries))

	var err error

	for i := range entries {
		before, unknown := walk.steps, len(walk.unknown)

		err = walk.walk(childPath(nil, entries[i].Name), entries[i].value, reflect.TypeFor[Flags]().Elem(), 1)
		if err != nil {
			break
		}

		steps[i] = walk.steps - before
		checks[i] = FlagCheck{Steps: steps[i]}

		if len(walk.unknown) > unknown {
			checks[i].Unknown = slices.Clone(walk.unknown[unknown:])
		}
	}

	t.fields, t.stack = walk.fields, walk.stack[:0]

	if err != nil {
		return nil, nil, err
	}

	flags := make(Flags, len(entries))

	err = t.DecodeEntries(entries, &flags)
	if err != nil {
		line := 0
		if t.doc != nil {
			line = t.doc.Line
		}

		return nil, nil, &DecodeError{Reason: reasonNoMatch, Line: line}
	}

	err = ValidateFlags(flags)
	if err != nil {
		return nil, nil, err
	}

	t.remember(entries, checks)

	return flags, steps, nil
}

// Checked gives the check that [FlagsTree.ReadEntries] made of the entry, when it read it and the file passed: the
// result is the one of [FlagsTree.CheckEntry] for the same text, without a second walk and decode of the flag. It
// reports false for any other entry (another text of the same name, a tree that nobody read, a tree that was released),
// and the caller checks it by [FlagsTree.CheckEntry]. The unknown paths of the result are the ones that the tree holds,
// shared with every other caller of the same entry: the caller reads them and never writes into them.
func (t *FlagsTree) Checked(entry *FlagEntry) (FlagCheck, bool) {
	got, ok := t.checked[entry.Name]
	if !ok || got.digest != entry.Digest {
		return FlagCheck{}, false
	}

	return got.check, true
}

// CheckEntry checks one flag of the file against the flag format, as [FlagsTree.UnknownFields] checks it as a part
// of the file. A flag that fails the check makes the check of the whole file fail. Call it after the decode of the
// entry: the check rewrites time nodes.
func (t *FlagsTree) CheckEntry(entry *FlagEntry) (FlagCheck, error) {
	if t.isJSON {
		return t.checkJSONEntry(entry)
	}

	walk := walker{fields: t.fields, stack: t.stack[:0], limit: t.maxSteps}
	defer func() { t.fields, t.stack = walk.fields, walk.stack[:0] }()

	err := walk.walk(childPath(nil, entry.Name), entry.value, reflect.TypeFor[Flags]().Elem(), 1)
	if err != nil {
		return FlagCheck{}, err
	}

	var flag Flag

	err = guardYAML(func() error { return entry.value.Decode(&flag) })
	if err != nil {
		// The text of the library error can hold a value; keep only that decoding failed.
		return FlagCheck{}, &DecodeError{Reason: reasonNoMatch, Line: entry.value.Line}
	}

	return FlagCheck{Unknown: walk.unknown, Steps: walk.steps}, nil
}

// Take claims the tree for one reader: it is true for the first call and false for every later one. A reader that is
// handed a tree reads it only when Take says it is the first, and parses the text itself otherwise, so that a tree that
// the first reader rewrote is never read by another.
func (t *FlagsTree) Take() bool { return !t.taken.Swap(true) }

// Release lets go of the nodes of the tree, so that the memory of a tree that was read is free as soon as its reader is
// done, and not when the last holder of the tree is. The tree is empty afterwards: the caller reads it no more.
func (t *FlagsTree) Release() {
	t.doc, t.jsonData, t.entries, t.fields, t.stack, t.checked = nil, nil, nil, nil, nil, nil
	t.isJSON, t.listed, t.plain = false, true, false
}

// StepsExceeded is [StepsExceeded] with the limit that the tree was read with.
func (t *FlagsTree) StepsExceeded(steps int) bool {
	return StepsExceeded(steps, WithMaxSteps(t.maxSteps))
}

// remember keeps the checks that [FlagsTree.ReadEntries] made, for [FlagsTree.Checked].
func (t *FlagsTree) remember(entries []FlagEntry, checks []FlagCheck) {
	if t.checked == nil {
		t.checked = make(map[string]checkedEntry, len(entries))
	}

	for i := range entries {
		t.checked[entries[i].Name] = checkedEntry{check: checks[i], digest: entries[i].Digest}
	}
}

// listEntries makes the list of [FlagsTree.Entries].
func (t *FlagsTree) listEntries() ([]FlagEntry, bool) {
	top, ok := t.topMapping()
	if !ok {
		return nil, false
	}

	entries := make([]FlagEntry, 0, len(top.Content)/keyPair)
	seen := make(map[string]struct{}, len(top.Content)/keyPair)

	var scratch []byte

	for i := 0; i+1 < len(top.Content); i += keyPair {
		key, value := top.Content[i], top.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != tagStr {
			return nil, false
		}

		if _, dup := seen[key.Value]; dup {
			return nil, false
		}

		seen[key.Value] = struct{}{}

		var plain bool

		scratch, plain = appendNode(scratch[:0], value)
		if !plain {
			return nil, false
		}

		entries = append(entries, FlagEntry{
			Name:   key.Value,
			Digest: sha256.Sum256(scratch),
			key:    key,
			value:  value,
		})
	}

	slices.SortFunc(entries, func(a, b FlagEntry) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		default:
			return 0
		}
	})

	return entries, true
}

// topMapping returns the mapping at the top of the document, when the document is one.
func (t *FlagsTree) topMapping() (*yaml.Node, bool) {
	if t.doc == nil || t.doc.Kind != yaml.DocumentNode || len(t.doc.Content) != 1 {
		return nil, false
	}

	top := t.doc.Content[0]

	return top, top.Kind == yaml.MappingNode && top.Tag == "!!map"
}

// StepsExceeded tells whether the checks of a file whose entries took steps in all are more than the check of a whole
// file allows (one step is taken by the top level itself): such a file reports no unknown fields. The limit is the
// one that opts set, [DefaultMaxSteps] if none.
func StepsExceeded(steps int, opts ...ReadOption) bool {
	return steps >= readLimit(opts)
}
