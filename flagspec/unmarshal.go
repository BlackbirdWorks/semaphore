package flagspec

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	reasonInvalidJSON  = "invalid JSON"
	reasonTrailingJSON = "unexpected data after the JSON value"
	reasonTooDeep      = "the document is too deep or too large"
	reasonNoMatch      = "the document does not match the format"

	maxDepth = 200
)

// DefaultMaxSteps is the work that the check of a flag file may take: one step for each node it visits. A file that
// takes more is too large to check: the Unmarshal readers return a [*DecodeError] ("the document is too deep or too
// large") and give no flags, and the relay, which serves the flags through its engine parser, reports no unknown
// fields for the file. Pass [WithMaxSteps] to a reader to change it.
const DefaultMaxSteps = 1_000_000

// reasonTimestamp is the reason of a date that is not read, and says which forms are: what GO Feature Flag reads. JSON
// and a quoted YAML or TOML value take RFC 3339 with a time zone.
const reasonTimestamp = "expected a timestamp: RFC 3339 with a time zone, such as 2030-01-01T12:00:00Z or " +
	"2030-01-01T12:00:00+02:00"

// reasonYAMLTimestamp is the reason for an unquoted YAML value, which is also read as a YAML timestamp (a date, or a
// date and time without a zone, which is UTC). JSON values and quoted values are never unquoted, so they never get it.
const reasonYAMLTimestamp = reasonTimestamp +
	" (YAML also reads an unquoted 2030-01-01 12:00:00 or 2030-01-01 as UTC)"

// keySetSmall is how many keys a keySet holds in a list before it builds a map: most mappings are small, and a scan of
// a few strings is cheaper than a map.
const keySetSmall = 8

// keyPair is the number of nodes of a mapping entry: the key and its value.
const keyPair = 2

// decimalBase is the base of an index in a path.
const decimalBase = 10

// DecodeInfo reports what a decoder noticed besides the document.
type DecodeInfo struct {
	// UnknownFields lists the paths of fields that the structs of this package do not know, for example
	// "objects[2].extra", sorted by key within each mapping. Documents are forward compatible:
	// unknown fields are reported, not fatal.
	UnknownFields []string
}

// flagsRead is a flag file that [readFlags] read: the flags, what the check of the format found, and the node tree.
type flagsRead struct {
	flags  Flags
	root   *yaml.Node
	info   DecodeInfo
	isJSON bool
}

// formatError wraps ErrUnsupportedFormat with the format name.
type formatError struct{ format string }

// document is the node tree of one document; node is nil for an empty one.
type document struct {
	node   *yaml.Node
	isJSON bool
}

// ReadOption changes how a reader of flag files works.
type ReadOption func(*readConfig)

type readConfig struct{ maxSteps int }

// walker checks a node tree against the Go types it will be decoded into. It is the place of every format rule
// of the readers, and it collects the unknown fields.
type walker struct {
	unknown []string
	// fields holds the field tables of the struct types met so far, see fieldsOf.
	fields map[reflect.Type]map[string]reflect.Type
	// stack holds the path elements of the nodes being visited, one for each level, so that visiting a node
	// allocates nothing for its path.
	stack   []pathElem
	steps   int
	merging int
	// limit is the largest number of steps, zero for [DefaultMaxSteps].
	limit int
}

// entry is one key and value of a mapping, merge keys expanded.
type mapEntry struct {
	value *yaml.Node
	key   string
	line  int
}

// keySet is a set of keys that costs nothing to make and no allocation for a small mapping.
type keySet struct {
	big   map[string]struct{}
	small [keySetSmall]string
	count int
}

// pathElem is the position of a node in the document, as a chain from the node to the root. It is built on the stack
// for every node the walker visits and turned into text only for an error or an unknown field.
type pathElem struct {
	parent  *pathElem
	key     string
	index   int
	indexed bool
}

// Unmarshal reads a Document from YAML or JSON. It rejects another kind or an unsupported apiVersion
// whole (*KindError, *UnsupportedVersionError) and reports unknown fields in DecodeInfo. It does not validate;
// call Validate. The rules of every Unmarshal function:
//   - YAML and JSON go through one reader: field names are case sensitive; duplicate keys, null keys, keys of a
//     free-form value that are no strings, NaN, infinity, a second YAML document and trailing JSON data are a
//     *DecodeError (a boolean, number or date key of a string-keyed map is its source text);
//   - an integer field rejects a fraction and an overflow; an integer value keeps its type (int, or uint64 above
//     the int64 range) and a float keeps float64, in both formats;
//   - anchors, aliases and merge keys are accepted on read (and never written);
//   - an error never contains the text of a value.
func Unmarshal(data []byte) (*Document, DecodeInfo, error) {
	var doc Document

	info, err := decodeDocument(data, DocumentKindManifest, &doc)
	if err != nil {
		return nil, DecodeInfo{}, err
	}

	return &doc, info, nil
}

// UnmarshalFlagSet reads a flag-set document from YAML or JSON. See Unmarshal.
func UnmarshalFlagSet(data []byte) (*FlagSetFile, DecodeInfo, error) {
	var doc FlagSetFile

	info, err := decodeDocument(data, DocumentKindFlagSet, &doc)
	if err != nil {
		return nil, DecodeInfo{}, err
	}

	return &doc, info, nil
}

// UnmarshalFlags reads a flag file. format is "yaml" (or empty) or "json"; toml is not read by this package
// (ErrUnsupportedFormat). Input that is valid JSON is read as JSON whatever the format says, as JSON is YAML;
// format "json" requires valid JSON. A flag file has no header: any top-level map is flag format v1.
func UnmarshalFlags(data []byte, format string, opts ...ReadOption) (Flags, DecodeInfo, error) {
	read, err := readFlags(data, format, readLimit(opts))
	if err != nil {
		return nil, DecodeInfo{}, err
	}

	return read.flags, read.info, nil
}

// UnmarshalFlagsTree is [UnmarshalFlags] that also gives the tree it read when the text is JSON, so that a reader of
// the same text that needs the unknown fields again takes them from the tree ([FlagsTree.UnknownFields]) and does not
// read the text again. The tree is nil for any other text (a YAML flag file is read by [ParseFlagsTree]).
func UnmarshalFlagsTree(data []byte, format string, opts ...ReadOption) (Flags, *FlagsTree, error) {
	limit := readLimit(opts)

	read, err := readFlags(data, format, limit)
	if err != nil {
		return nil, nil, err
	}

	if !read.isJSON || read.root == nil {
		return read.flags, nil, nil
	}

	// the document node that a YAML text has above its root, so that the tree lists its entries as a YAML tree does
	doc := &yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{read.root}, Line: read.root.Line}

	return read.flags, &FlagsTree{doc: doc, maxSteps: limit}, nil
}

// readFlags is [UnmarshalFlags] with the node tree it read.
func readFlags(data []byte, format string, limit int) (*flagsRead, error) {
	requireJSON := false

	switch strings.ToLower(format) {
	case "", FormatYAML, "yml":
	case FormatJSON:
		requireJSON = true
	default:
		return nil, &formatError{format: format}
	}

	parsed, err := parse(data, requireJSON)
	if err != nil {
		return nil, err
	}

	root := parsed.node

	flags := Flags{}

	info, err := decodeNode(root, &flags, limit)
	if err != nil {
		return nil, err
	}

	return &flagsRead{flags: flags, info: info, root: root, isJSON: parsed.isJSON}, nil
}

func (e *formatError) Error() string {
	return ErrUnsupportedFormat.Error() + ": " + strconv.Quote(e.format)
}

func (*formatError) Is(target error) bool { return target == ErrUnsupportedFormat }

func decodeDocument(data []byte, wantKind string, out any) (DecodeInfo, error) {
	parsed, err := parse(data, false)
	if err != nil {
		return DecodeInfo{}, err
	}

	root := parsed.node

	apiVersion, kind, readable := headerOf(root)
	if !readable {
		return decodeNode(root, out, 0) // reports what is wrong with the mapping
	}

	err = checkHeader(apiVersion, kind, wantKind)
	if err != nil {
		return DecodeInfo{}, err
	}

	return decodeNode(root, out, 0)
}

// checkHeader gates a document on its kind and apiVersion.
func checkHeader(apiVersion, kind, wantKind string) error {
	if kind != wantKind {
		return &KindError{Got: kind, Want: wantKind}
	}

	if apiVersion != APIVersion {
		return &UnsupportedVersionError{Got: apiVersion, Supported: APIVersion}
	}

	return nil
}

// decodeNode checks the node against the type of out, collects the unknown fields and decodes.
func decodeNode(root *yaml.Node, out any, limit int) (DecodeInfo, error) {
	var info DecodeInfo

	if root == nil {
		return info, nil
	}

	walk := walker{limit: limit}

	err := walk.walk(nil, root, reflect.TypeOf(out).Elem(), 0)
	if err != nil {
		return DecodeInfo{}, err
	}

	if flagsPtr, ok := out.(*Flags); ok {
		if resolved := resolve(root); resolved != nil && resolved.Kind == yaml.MappingNode && !hasTopMerge(resolved) {
			*flagsPtr = make(Flags, len(resolved.Content)/keyPair)

			err = decodeMappingChunks(resolved, flagsPtr)
			if err != nil {
				return DecodeInfo{}, &DecodeError{Reason: reasonNoMatch, Line: root.Line}
			}

			info.UnknownFields = walk.unknown

			return info, nil
		}
	}

	err = guardYAML(func() error { return root.Decode(out) })
	if err != nil {
		// The text of the library error can hold a value; keep only that decoding failed.
		return DecodeInfo{}, &DecodeError{Reason: reasonNoMatch, Line: root.Line}
	}

	info.UnknownFields = walk.unknown

	return info, nil
}

// validJSON reports whether data is one JSON value. A repeated member name and invalid UTF-8 are accepted, as
// encoding/json (v1) accepted them.
func validJSON(data []byte) bool {
	return jsontext.Value(data).IsValid(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
}

// parse reads one YAML or JSON document into a node tree. the node of the result is nil for an empty document.
func parse(data []byte, requireJSON bool) (document, error) {
	if requireJSON {
		root, err := jsonTree(data)
		if err != nil {
			derr, ok := errors.AsType[*DecodeError](err)
			if ok && derr.Reason == reasonTrailingJSON {
				return document{}, &DecodeError{Reason: reasonInvalidJSON}
			}

			return document{}, err
		}

		return document{node: root, isJSON: true}, nil
	}

	if validJSON(data) {
		root, err := jsonTree(data)

		return document{node: root, isJSON: true}, err
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))

	var doc yaml.Node

	err := guardYAML(func() error { return dec.Decode(&doc) })
	if errors.Is(err, io.EOF) {
		return document{}, nil
	}

	if err != nil {
		return document{}, &DecodeError{Reason: "syntax error", Line: errorLine(err)}
	}

	var extra yaml.Node

	err = guardYAML(func() error { return dec.Decode(&extra) })
	if !errors.Is(err, io.EOF) {
		return document{}, &DecodeError{Reason: "only one YAML document is allowed", Line: extra.Line}
	}

	return document{node: &doc}, nil
}

// errorLine extracts the line number of a yaml.v3 syntax error ("yaml: line 3: ...") and nothing else.
func errorLine(err error) int {
	_, rest, found := strings.Cut(err.Error(), "line ")
	if !found {
		return 0
	}

	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}

	line, convErr := strconv.Atoi(rest[:end])
	if convErr != nil {
		return 0
	}

	return line
}

// headerOf reads the apiVersion and kind scalars of the top-level mapping. readable is false when the mapping
// itself is malformed (duplicate or non-string keys, a bad merge).
func headerOf(root *yaml.Node) (string, string, bool) {
	node := resolve(root)
	if node == nil || node.Kind != yaml.MappingNode {
		return "", "", true
	}

	// The entries include the ones that a merge key brings in.
	walk := walker{}

	list, err := walk.entries(nil, node, false)
	if err != nil {
		return "", "", false
	}

	var apiVersion, kind string

	for _, item := range list {
		value := resolve(item.value)
		if value == nil || value.Kind != yaml.ScalarNode {
			continue
		}

		switch item.key {
		case "apiVersion":
			apiVersion = value.Value
		case "kind":
			kind = value.Value
		}
	}

	return apiVersion, kind, true
}

// resolve follows documents and aliases to the node they stand for.
func resolve(node *yaml.Node) *yaml.Node {
	for node != nil && (node.Kind == yaml.DocumentNode || node.Kind == yaml.AliasNode) {
		if node.Kind == yaml.AliasNode {
			node = node.Alias

			continue
		}

		if len(node.Content) == 0 {
			return nil
		}

		node = node.Content[0]
	}

	return node
}

// WithMaxSteps sets the work that the check of a flag file may take (default [DefaultMaxSteps]). A value of zero or
// less keeps the default.
func WithMaxSteps(limit int) ReadOption {
	return func(cfg *readConfig) {
		if limit > 0 {
			cfg.maxSteps = limit
		}
	}
}

// readLimit is the step limit that the options set, [DefaultMaxSteps] when they set none.
func readLimit(opts []ReadOption) int {
	cfg := readConfig{maxSteps: DefaultMaxSteps}

	for _, opt := range opts {
		opt(&cfg)
	}

	return cfg.maxSteps
}

func (w *walker) maxSteps() int {
	if w.limit > 0 {
		return w.limit
	}

	return DefaultMaxSteps
}

// enter puts the position of a child on the stack. The pointer stays valid until the matching leave: when the stack
// grows, the elements above it are copies of what the old array held, and nothing writes to a level below the top.
func (w *walker) enter(parent *pathElem, key string, index int, indexed bool) *pathElem {
	w.stack = append(w.stack, pathElem{parent: parent, key: key, index: index, indexed: indexed})

	return &w.stack[len(w.stack)-1]
}

// fieldsOf returns the yaml names of the fields of a struct and their types. The walker reads a type once: a file holds
// many mappings of the same few types.
func (w *walker) fieldsOf(typ reflect.Type) map[string]reflect.Type {
	if fields, known := w.fields[typ]; known {
		return fields
	}

	fields := make(map[string]reflect.Type, typ.NumField())

	for field := range typ.Fields() {
		name, options, _ := strings.Cut(field.Tag.Get("yaml"), ",")

		switch {
		case options == "inline" && field.Type.Kind() == reflect.Struct:
			maps.Copy(fields, w.fieldsOf(field.Type)) // the keys of an embedded struct are keys of this one
		case name != "" && name != "-":
			fields[name] = field.Type
		}
	}

	if w.fields == nil {
		w.fields = map[reflect.Type]map[string]reflect.Type{}
	}

	w.fields[typ] = fields

	return fields
}

func (w *walker) leave() { w.stack = w.stack[:len(w.stack)-1] }

func (*walker) fail(path *pathElem, node *yaml.Node, reason string) error {
	return &DecodeError{Path: path.String(), Reason: reason, Line: node.Line}
}

func (w *walker) walk(path *pathElem, node *yaml.Node, typ reflect.Type, depth int) error {
	w.steps++
	if w.steps > w.maxSteps() || depth > maxDepth {
		return &DecodeError{Path: path.String(), Reason: reasonTooDeep}
	}

	node = resolve(node)
	if node == nil || node.Kind == yaml.ScalarNode && node.Tag == tagNull {
		return nil
	}

	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	if isTimeType(typ) {
		return w.walkTimeOf(path, node, typ)
	}

	switch typ.Kind() { //nolint:exhaustive // the other kinds are not part of the format
	case reflect.Interface:
		return w.walkAny(path, node, depth)
	case reflect.Struct, reflect.Map:
		return w.walkMapping(path, node, typ, depth)
	case reflect.Slice:
		return w.walkSlice(path, node, typ, depth)
	default:
		return w.walkScalar(path, node, typ)
	}
}

// timestampReason picks the reason for a node: the YAML hint only for a plain (unquoted) YAML scalar.
func timestampReason(node *yaml.Node) string {
	const quoted = yaml.DoubleQuotedStyle | yaml.SingleQuotedStyle | yaml.LiteralStyle | yaml.FoldedStyle

	if node.Kind == yaml.ScalarNode && node.Style&quoted == 0 {
		return reasonYAMLTimestamp
	}

	return reasonTimestamp
}

// isTimeType tells a [time.Time] (the times of a manifest) and a [UTCTime] (the dates of a flag).
func isTimeType(typ reflect.Type) bool {
	return typ == reflect.TypeFor[UTCTime]() || typ.PkgPath() == "time" && typ.Name() == "Time"
}

func (w *walker) walkTimeOf(path *pathElem, node *yaml.Node, typ reflect.Type) error {
	if typ == reflect.TypeFor[UTCTime]() {
		return w.walkDate(path, node)
	}

	return w.walkTime(path, node)
}

// walkDate checks a date of a flag: a scalar, quoted or not, in one of the forms of [DateForms]. A date without a
// zone is UTC. The node is left as it is: [UTCTime] reads its text when the flag is decoded.
func (w *walker) walkDate(path *pathElem, node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || (node.Tag != tagStr && node.Tag != tagTimestamp) {
		return w.fail(path, node, DateForms)
	}

	if node.Tag == tagTimestamp {
		var when time.Time

		err := guardYAML(func() error { return node.Decode(&when) })
		if err != nil || !inRange(when.UTC()) {
			return w.fail(path, node, DateForms)
		}

		return nil
	}

	_, err := ParseUTC(node.Value)
	if err != nil {
		return w.fail(path, node, DateForms) // the path and the line say where; the text of a date is not repeated
	}

	return nil
}

func (w *walker) walkTime(path *pathElem, node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return w.fail(path, node, timestampReason(node))
	}

	if node.Tag == tagStr {
		_, err := time.Parse(time.RFC3339Nano, node.Value)

		// A node with an anchor is shared with its aliases: it is not turned into a timestamp for all of them.
		if err != nil || node.Anchor != "" {
			return w.fail(path, node, timestampReason(node))
		}

		node.Tag, node.Style = tagTimestamp, 0
	}

	if node.Tag != tagTimestamp {
		return w.fail(path, node, timestampReason(node))
	}

	var when time.Time

	err := guardYAML(func() error { return node.Decode(&when) })
	if err != nil {
		return w.fail(path, node, timestampReason(node))
	}

	return nil
}

func (w *walker) walkSlice(path *pathElem, node *yaml.Node, typ reflect.Type, depth int) error {
	if node.Kind != yaml.SequenceNode {
		return w.fail(path, node, "expected a list")
	}

	strict := typ == reflect.TypeFor[MemberList]() ||
		(path != nil && path.key == "apiKeys" && typ == reflect.TypeFor[[]string]())

	for i, item := range node.Content {
		itemPath := w.enter(path, "", i, true)

		var err error
		if strict {
			err = w.strictString(itemPath, item)
		}

		if err == nil {
			err = w.walk(itemPath, item, typ.Elem(), depth+1)
		}

		w.leave()

		if err != nil {
			return err
		}
	}

	return nil
}

// strictString rejects an item of a member list or apiKeys list that is null or is not a string: the generic decoder
// would drop the first and turn the other into text.
func (w *walker) strictString(path *pathElem, original *yaml.Node) error {
	item := resolve(original)

	switch {
	case item == nil || item.Kind == yaml.ScalarNode && item.Tag == tagNull:
		return w.fail(path, original, "must not be null")
	case item.Kind != yaml.ScalarNode || item.Tag != tagStr:
		return w.fail(path, original, "expected a string")
	}

	return nil
}

// textKey tells whether a key node is a scalar that a string-keyed map takes by its source text, as the YAML library
// reads GO Feature Flag's string-keyed maps: a boolean (True), a number (1, 1.0, 0x10, 1e3) or a date key is the text
// as written. A null key, a binary or custom-tagged scalar, and a mapping or list as key are not.
func textKey(key *yaml.Node) bool {
	if key.Kind != yaml.ScalarNode {
		return false
	}

	switch key.Tag {
	case tagStr, tagBool, tagInt, tagFloat, tagTimestamp:
		return true
	default:
		return false
	}
}

// isMergeKey matches gopkg.in/yaml.v3's isMerge: only a scalar "<<" with the merge tag expands as a merge.
func isMergeKey(key *yaml.Node) bool {
	return key != nil && key.Kind == yaml.ScalarNode && key.Tag == tagMerge && key.Value == "<<"
}

func hasTopMerge(node *yaml.Node) bool {
	for i := 0; i+1 < len(node.Content); i += keyPair {
		if isMergeKey(resolve(node.Content[i])) {
			return true
		}
	}

	return false
}

// acceptKey tells whether a key node is a string or a merge key, or, with textKeys, a scalar that [textKey] takes.
func acceptKey(key *yaml.Node, textKeys bool) bool {
	if key == nil || key.Kind != yaml.ScalarNode {
		return false
	}

	return key.Tag == tagStr || isMergeKey(key) || textKeys && textKey(key)
}

// notStringReason is the message for a key that is not read as a string here: it names the key text and says what to
// do, as a null key, a key inside a free-form value or at a field position is refused where a boolean, number or date
// key of a string-keyed map is taken by its text.
func notStringReason(key *yaml.Node) string {
	if key == nil || key.Kind != yaml.ScalarNode {
		return "keys must be strings: this key is a mapping or a list, write a scalar key"
	}

	return "keys must be strings: the key " + key.Value + " is not a string here, quote it (" +
		strconv.Quote(key.Value) + ")"
}

// entries lists the entries of a mapping, rejecting non-string and duplicate keys. With textKeys (the mapping is read
// into a string-keyed Go map, such as variations, percentage or metadata), a boolean, numeric or date key is taken by
// its source text; the entries of a free-form value (any) keep to string keys, as such a map cannot be written as JSON.
func (w *walker) entries(path *pathElem, node *yaml.Node, textKeys bool) ([]mapEntry, error) {
	list := make([]mapEntry, 0, len(node.Content)/keyPair)

	var explicit keySet

	var merged []mapEntry

	for i := 0; i+1 < len(node.Content); i += 2 {
		if w.merging > 0 {
			w.steps++
			if w.steps > w.maxSteps() {
				return nil, &DecodeError{Path: path.String(), Reason: reasonTooDeep, Line: node.Content[i].Line}
			}
		}

		key := resolve(node.Content[i])

		if !acceptKey(key, textKeys) {
			return nil, w.fail(path, node.Content[i], notStringReason(key))
		}

		if isMergeKey(key) {
			more, err := w.mergeEntries(path, node.Content[i+1], textKeys)
			if err != nil {
				return nil, err
			}

			merged = append(merged, more...)

			continue
		}

		if !explicit.add(key.Value) {
			return nil, w.fail(childPath(path, key.Value), key, "duplicate key")
		}

		list = append(list, mapEntry{key: key.Value, value: node.Content[i+1], line: key.Line})
	}

	for _, entry := range merged {
		if explicit.add(entry.key) {
			list = append(list, entry)
		}
	}

	if len(list) > 1 {
		slices.SortFunc(list, func(a, b mapEntry) int { return strings.Compare(a.key, b.key) })
	}

	return list, nil
}

// add puts a key in the set and tells whether it was not in it yet.
func (k *keySet) add(key string) bool {
	if k.big != nil {
		if _, dup := k.big[key]; dup {
			return false
		}

		k.big[key] = struct{}{}

		return true
	}

	if slices.Contains(k.small[:k.count], key) {
		return false
	}

	if k.count < keySetSmall {
		k.small[k.count] = key
		k.count++

		return true
	}

	k.big = make(map[string]struct{}, keyPair*keySetSmall)
	for _, held := range k.small {
		k.big[held] = struct{}{}
	}

	k.big[key] = struct{}{}

	return true
}

// mergeEntries expands the value of a "<<" merge key: a mapping or a list of mappings.
func (w *walker) mergeEntries(path *pathElem, value *yaml.Node, textKeys bool) ([]mapEntry, error) {
	target := resolve(value)
	if target == nil {
		return nil, nil
	}

	w.merging++
	defer func() { w.merging-- }()

	if w.merging > maxDepth || w.steps > w.maxSteps() {
		return nil, &DecodeError{Path: path.String(), Reason: reasonTooDeep, Line: target.Line}
	}

	switch target.Kind { //nolint:exhaustive // only mappings and lists of mappings can be merged
	case yaml.MappingNode:
		w.steps++
		if w.steps > w.maxSteps() {
			return nil, &DecodeError{Path: path.String(), Reason: reasonTooDeep, Line: target.Line}
		}

		return w.entries(path, target, textKeys)
	case yaml.SequenceNode:
		return w.mergeSequence(path, target, textKeys)
	default:
		return nil, w.fail(path, target, "a merge key needs a mapping")
	}
}

func (w *walker) mergeSequence(path *pathElem, target *yaml.Node, textKeys bool) ([]mapEntry, error) {
	w.steps++
	if w.steps > w.maxSteps() {
		return nil, &DecodeError{Path: path.String(), Reason: reasonTooDeep, Line: target.Line}
	}

	var all []mapEntry

	for _, item := range target.Content {
		w.steps++
		if w.steps > w.maxSteps() {
			return nil, &DecodeError{Path: path.String(), Reason: reasonTooDeep, Line: item.Line}
		}

		elem := resolve(item)
		if elem == nil || elem.Kind != yaml.MappingNode {
			return nil, w.fail(path, elem, "a merge key needs a mapping")
		}

		more, err := w.entries(path, elem, textKeys)
		if err != nil {
			return nil, err
		}

		all = append(all, more...)
	}

	return all, nil
}

// strictKeys reports the types whose unknown key is an error and no warning: in the mappings of lru and breaker a
// misspelled key (or the old cache key next to lru) cannot silently lose a limit. The rest of the file stays forward
// compatible.
func strictKeys(typ reflect.Type) bool {
	return typ == reflect.TypeFor[SegmentLRU]() || typ == reflect.TypeFor[LRUSettings]() ||
		typ == reflect.TypeFor[BreakerSettings]()
}

func (w *walker) walkMapping(path *pathElem, node *yaml.Node, typ reflect.Type, depth int) error {
	if node.Kind != yaml.MappingNode {
		return w.fail(path, node, "expected a mapping")
	}

	list, err := w.entries(path, node, typ.Kind() == reflect.Map)
	if err != nil {
		return err
	}

	var fields map[string]reflect.Type

	if typ.Kind() == reflect.Struct {
		fields = w.fieldsOf(typ)
	}

	for _, item := range list {
		child := w.enter(path, item.key, 0, false)

		if typ.Kind() == reflect.Map {
			err = w.walk(child, item.value, typ.Elem(), depth+1)
		} else if fieldType, known := fields[item.key]; known {
			err = w.walk(child, item.value, fieldType, depth+1)
		} else if strictKeys(typ) {
			err = w.fail(child, item.value, "unknown key")
		} else {
			w.unknown = append(w.unknown, child.String())
		}

		w.leave()

		if err != nil {
			return err
		}
	}

	return nil
}

// walkDuration checks a [Duration]: a string such as "30s", above zero.
func (w *walker) walkDuration(path *pathElem, node *yaml.Node) error {
	var duration Duration

	err := duration.UnmarshalYAML(node)
	if err != nil {
		return w.fail(path, node, err.Error())
	}

	return nil
}

func (w *walker) walkScalar(path *pathElem, node *yaml.Node, typ reflect.Type) error {
	if node.Kind != yaml.ScalarNode {
		return w.fail(path, node, "expected a scalar value")
	}

	if typ == reflect.TypeFor[Duration]() {
		return w.walkDuration(path, node)
	}

	switch typ.Kind() { //nolint:exhaustive // the other kinds are not part of the format
	case reflect.String:
		return nil
	case reflect.Bool:
		if node.Tag != tagBool {
			return w.fail(path, node, "expected a boolean")
		}

		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return w.walkInteger(path, node, typ, true)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return w.walkInteger(path, node, typ, false)
	case reflect.Float32, reflect.Float64:
		if node.Tag != tagInt && node.Tag != tagFloat {
			return w.fail(path, node, "expected a number")
		}

		return w.checkNumber(path, node)
	default:
		return w.fail(path, node, "unsupported type")
	}
}

// walkInteger checks a scalar against an integer type: no fraction, no overflow.
func (w *walker) walkInteger(path *pathElem, node *yaml.Node, typ reflect.Type, signed bool) error {
	if node.Tag == tagFloat && isDigits(node.Value) {
		return w.fail(path, node, "integer out of range") // yaml reads an integer above 64 bits as a float
	}

	if node.Tag != tagInt {
		if signed {
			return w.fail(path, node, "expected an integer")
		}

		return w.fail(path, node, "expected an unsigned integer")
	}

	text := strings.ReplaceAll(node.Value, "_", "")

	var err error
	if signed {
		_, err = strconv.ParseInt(text, 0, typ.Bits())
	} else {
		_, err = strconv.ParseUint(text, 0, typ.Bits())
	}

	if err != nil {
		return w.fail(path, node, "integer out of range")
	}

	return nil
}

// checkNumber rejects NaN and infinity. An integer beyond 64 bits is read as a float64, rounded if it must be, as GO
// Feature Flag reads it (yaml.v3 and encoding/json both do), so a flag file with one is not refused.
func (w *walker) checkNumber(path *pathElem, node *yaml.Node) error {
	if node.Tag != tagFloat {
		return nil
	}

	switch strings.ToLower(strings.TrimLeft(node.Value, "+-")) {
	case ".nan", ".inf":
		return w.fail(path, node, "NaN and infinity are not allowed")
	}

	return nil
}

// isDigits reports whether a number is spelled as an integer (no fraction, no exponent).
func isDigits(text string) bool {
	return strings.Trim(text, "+-0123456789_") == ""
}

// walkAny checks a value of a free-form position (variation values, metadata): any scalar, list or mapping.
func (w *walker) walkAny(path *pathElem, node *yaml.Node, depth int) error {
	switch node.Kind { //nolint:exhaustive // documents and aliases are resolved before
	case yaml.ScalarNode:
		switch node.Tag {
		case tagStr, tagBool, tagTimestamp, tagInt, tagNull:
			return nil
		case tagFloat:
			return w.checkNumber(path, node)
		default:
			return w.fail(path, node, "unsupported value type")
		}
	case yaml.SequenceNode:
		for i, item := range node.Content {
			err := w.walk(w.enter(path, "", i, true), item, reflect.TypeFor[any](), depth+1)
			w.leave()

			if err != nil {
				return err
			}
		}

		return nil
	case yaml.MappingNode:
		list, err := w.entries(path, node, false)
		if err != nil {
			return err
		}

		for _, item := range list {
			err = w.walk(w.enter(path, item.key, 0, false), item.value, reflect.TypeFor[any](), depth+1)
			w.leave()

			if err != nil {
				return err
			}
		}

		return nil
	default:
		return w.fail(path, node, "unsupported value")
	}
}

func childPath(path *pathElem, key string) *pathElem {
	return &pathElem{parent: path, key: key}
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}

	return path + "." + key
}

// String is the path as it is shown: keys joined by dots, list positions in brackets ("flags.a.rules[2].name"). The
// text is built by copying, so that the result holds nothing of the chain: a chain on the stack stays there.
func (p *pathElem) String() string {
	return string(p.appendTo(nil))
}

func (p *pathElem) appendTo(buf []byte) []byte {
	if p == nil {
		return buf
	}

	buf = p.parent.appendTo(buf)

	switch {
	case p.indexed:
		buf = append(buf, '[')
		buf = strconv.AppendInt(buf, int64(p.index), decimalBase)

		return append(buf, ']')
	case len(buf) == 0:
		return append(buf, p.key...)
	default:
		buf = append(buf, '.')

		return append(buf, p.key...)
	}
}

// jsonTree reads valid JSON into a node tree, so that JSON and YAML share the walker and the decoder. Strings
// are double quoted nodes (always strings); numbers are ints or floats by their spelling.
func jsonTree(data []byte) (*yaml.Node, error) {
	dec := jsontext.NewDecoder(
		bytes.NewReader(data),
		jsontext.AllowDuplicateNames(true),
		jsontext.AllowInvalidUTF8(true),
	)

	node, err := buildJSON(dec, 0)
	if err != nil {
		return nil, err
	}

	_, err = dec.ReadToken()
	if !errors.Is(err, io.EOF) {
		return nil, &DecodeError{Reason: reasonTrailingJSON}
	}

	return node, nil
}

func buildJSON(dec *jsontext.Decoder, depth int) (*yaml.Node, error) {
	if depth > maxDepth {
		return nil, &DecodeError{Reason: reasonTooDeep}
	}

	tok, err := dec.ReadToken()
	if err != nil {
		return nil, &DecodeError{Reason: reasonInvalidJSON}
	}

	switch tok.Kind() {
	case jsontext.KindBeginObject:
		return buildJSONContainer(dec, depth, yaml.MappingNode, tagMap)
	case jsontext.KindBeginArray:
		return buildJSONContainer(dec, depth, yaml.SequenceNode, tagSeq)
	case jsontext.KindString:
		return scalarNode(tagStr, tok.String(), yaml.DoubleQuotedStyle), nil
	case jsontext.KindNumber:
		return jsonNumber(tok.String())
	case jsontext.KindTrue, jsontext.KindFalse:
		return scalarNode(tagBool, strconv.FormatBool(tok.Bool()), 0), nil
	case jsontext.KindNull, jsontext.KindInvalid, jsontext.KindEndObject, jsontext.KindEndArray:
		return nullNode(), nil
	}

	return nullNode(), nil
}

func buildJSONContainer(dec *jsontext.Decoder, depth int, kind yaml.Kind, tag string) (*yaml.Node, error) {
	node := &yaml.Node{Kind: kind, Tag: tag}

	closing := jsontext.Kind(']')
	if kind == yaml.MappingNode {
		closing = '}'
	}

	for dec.PeekKind() != closing {
		if kind == yaml.MappingNode {
			tok, err := dec.ReadToken()
			if err != nil || tok.Kind() != '"' {
				return nil, &DecodeError{Reason: reasonInvalidJSON}
			}

			node.Content = append(node.Content, scalarNode(tagStr, tok.String(), yaml.DoubleQuotedStyle))
		}

		child, err := buildJSON(dec, depth+1)
		if err != nil {
			return nil, err
		}

		node.Content = append(node.Content, child)
	}

	_, err := dec.ReadToken() // the closing delimiter
	if err != nil {
		return nil, &DecodeError{Reason: reasonInvalidJSON}
	}

	return node, nil
}

// jsonNumber classifies a JSON number by its spelling: no fraction or exponent is an integer.
func jsonNumber(text string) (*yaml.Node, error) {
	if !strings.ContainsAny(text, ".eE") {
		_, intErr := strconv.ParseInt(text, 10, 64)
		if intErr == nil {
			return scalarNode(tagInt, text, 0), nil
		}

		_, uintErr := strconv.ParseUint(text, 10, 64)
		if uintErr == nil {
			return scalarNode(tagInt, text, 0), nil
		}

		// beyond 64 bits: a float64, as encoding/json reads it in GO Feature Flag
		return floatNode(text)
	}

	return floatNode(text)
}

// floatNode is the node of a number that is read as a float64: it must be finite.
func floatNode(text string) (*yaml.Node, error) {
	number, err := strconv.ParseFloat(text, 64)
	if err != nil || number-number != 0 {
		return nil, &DecodeError{Reason: "number out of range"}
	}

	return scalarNode(tagFloat, text, 0), nil
}
