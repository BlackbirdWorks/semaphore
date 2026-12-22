package flagspec

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/json/jsontext"
	"errors"
	"io"
	"reflect"
	"slices"

	"gopkg.in/yaml.v3"
)

// ParseJSONFlagsTree scans a JSON flag file once into a [FlagsTree] whose entries each carry their raw JSON value
// slice and content digest. A file that is not a plain top-level object with unique string keys yields a non-plain tree
// so callers fall back to whole-file decoding.
func ParseJSONFlagsTree(data []byte, opts ...ReadOption) (*FlagsTree, error) {
	limit := readLimit(opts)

	dec := jsontext.NewDecoder(
		bytes.NewReader(data),
		jsontext.AllowDuplicateNames(true),
		jsontext.AllowInvalidUTF8(true),
	)

	tok, err := dec.ReadToken()
	if err != nil {
		return nil, &DecodeError{Reason: reasonInvalidJSON}
	}

	if tok.Kind() != jsontext.KindBeginObject {
		if !validJSONDocument(data) {
			return nil, &DecodeError{Reason: reasonInvalidJSON}
		}

		return &FlagsTree{jsonData: data, isJSON: true, listed: true, plain: false, maxSteps: limit}, nil
	}

	entries, plain, err := scanJSONObjectEntries(dec, data)
	if err != nil {
		return nil, err
	}

	if !plain {
		return &FlagsTree{jsonData: data, isJSON: true, listed: true, plain: false, maxSteps: limit}, nil
	}

	sortFlagEntries(entries)

	return &FlagsTree{
		jsonData: data,
		entries:  entries,
		isJSON:   true,
		listed:   true,
		plain:    true,
		maxSteps: limit,
	}, nil
}

func scanJSONObjectEntries(dec *jsontext.Decoder, data []byte) ([]FlagEntry, bool, error) {
	var entries []FlagEntry

	seen := map[string]struct{}{}
	arena := make([]byte, 0, len(data))
	hasher := sha256.New()

	for dec.PeekKind() != jsontext.KindEndObject {
		keyTok, keyErr := dec.ReadToken()
		if keyErr != nil || keyTok.Kind() != jsontext.KindString {
			return nil, false, &DecodeError{Reason: reasonInvalidJSON}
		}

		name := keyTok.String()
		if _, dup := seen[name]; dup {
			if !validJSONDocument(data) {
				return nil, false, &DecodeError{Reason: reasonInvalidJSON}
			}

			return nil, false, nil
		}

		seen[name] = struct{}{}

		val, valErr := dec.ReadValue()
		if valErr != nil {
			return nil, false, &DecodeError{Reason: reasonInvalidJSON}
		}

		start := len(arena)
		arena = append(arena, val...)
		raw := arena[start:len(arena):len(arena)]

		hasher.Reset()
		_, _ = hasher.Write([]byte{'J', 0})
		_, _ = hasher.Write(raw)

		var digest [sha256.Size]byte

		hasher.Sum(digest[:0])

		entries = append(entries, FlagEntry{
			Name:   name,
			Digest: digest,
			raw:    raw,
		})
	}

	_, endErr := dec.ReadToken()
	if endErr != nil {
		return nil, false, &DecodeError{Reason: reasonInvalidJSON}
	}

	_, eofErr := dec.ReadToken()
	if !errors.Is(eofErr, io.EOF) {
		return nil, false, &DecodeError{Reason: "unexpected data after the JSON value"}
	}

	return entries, true, nil
}

// IsJSON reports whether the tree was constructed from JSON flag entries via [ParseJSONFlagsTree].
func (t *FlagsTree) IsJSON() bool { return t != nil && t.isJSON }

// EncodeJSONEntries builds a JSON object containing only the given entries from a [ParseJSONFlagsTree] tree.
func EncodeJSONEntries(entries []FlagEntry) []byte {
	const (
		jsonBraces = 2
		keyPunct   = 3
	)

	size := jsonBraces + len(entries)
	for i := range entries {
		size += len(entries[i].Name) + keyPunct + len(entries[i].raw)
	}

	buf := make([]byte, 0, size)
	buf = append(buf, '{')

	for i := range entries {
		if i > 0 {
			buf = append(buf, ',')
		}

		// AppendQuote writes U+FFFD for invalid UTF-8 bytes and returns an error only to flag that replacement occurred.
		//nolint:errcheck // input key is valid UTF-8
		buf, _ = jsontext.AppendQuote(buf, entries[i].Name)

		buf = append(buf, ':')
		buf = append(buf, entries[i].raw...)
	}

	return append(buf, '}')
}

func validJSONDocument(data []byte) bool {
	dec := jsontext.NewDecoder(
		bytes.NewReader(data),
		jsontext.AllowDuplicateNames(true),
		jsontext.AllowInvalidUTF8(true),
	)

	err := dec.SkipValue()
	if err != nil {
		return false
	}

	_, err = dec.ReadToken()

	return errors.Is(err, io.EOF)
}

func decodeMappingChunks(root *yaml.Node, out any) error {
	for start := 0; start < len(root.Content); start += keyPair * decodeChunk {
		end := min(start+keyPair*decodeChunk, len(root.Content))
		chunk := yaml.Node{Kind: yaml.MappingNode, Tag: tagMap, Content: root.Content[start:end]}

		decErr := guardYAML(func() error { return chunk.Decode(out) })
		if decErr != nil {
			return &libraryError{err: decErr}
		}
	}

	return nil
}

func sortFlagEntries(entries []FlagEntry) {
	slices.SortFunc(entries, func(a, b FlagEntry) int { return cmp.Compare(a.Name, b.Name) })
}

func (t *FlagsTree) readJSONEntries(entries []FlagEntry) (Flags, []int, error) {
	if len(entries) == 0 {
		return Flags{}, []int{}, nil
	}

	buf := EncodeJSONEntries(entries)

	root, err := jsonTree(buf)
	if err != nil {
		return nil, nil, err
	}

	if root.Kind != yaml.MappingNode || len(root.Content) != keyPair*len(entries) {
		return nil, nil, &DecodeError{Reason: reasonInvalidJSON}
	}

	walk := walker{fields: t.fields, stack: t.stack[:0], limit: t.maxSteps}
	steps := make([]int, len(entries))
	checks := make([]FlagCheck, len(entries))

	for i := range entries {
		before, unknown := walk.steps, len(walk.unknown)
		valNode := root.Content[keyPair*i+1]

		err = walk.walk(childPath(nil, entries[i].Name), valNode, reflect.TypeFor[Flags]().Elem(), 1)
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

	err = decodeMappingChunks(root, &flags)
	if err != nil {
		return nil, nil, &DecodeError{Reason: reasonNoMatch, Line: root.Line}
	}

	err = ValidateFlags(flags)
	if err != nil {
		return nil, nil, err
	}

	t.remember(entries, checks)

	return flags, steps, nil
}

func (t *FlagsTree) checkJSONEntry(entry *FlagEntry) (FlagCheck, error) {
	buf := EncodeJSONEntries([]FlagEntry{*entry})

	root, err := jsonTree(buf)
	if err != nil {
		return FlagCheck{}, err
	}

	if root.Kind != yaml.MappingNode || len(root.Content) != keyPair {
		return FlagCheck{}, &DecodeError{Reason: reasonInvalidJSON}
	}

	walk := walker{fields: t.fields, stack: t.stack[:0], limit: t.maxSteps}
	defer func() { t.fields, t.stack = walk.fields, walk.stack[:0] }()

	err = walk.walk(childPath(nil, entry.Name), root.Content[1], reflect.TypeFor[Flags]().Elem(), 1)
	if err != nil {
		return FlagCheck{}, err
	}

	var flag Flag

	err = guardYAML(func() error { return root.Content[1].Decode(&flag) })
	if err != nil {
		return FlagCheck{}, &DecodeError{Reason: reasonNoMatch, Line: root.Content[1].Line}
	}

	return FlagCheck{Unknown: walk.unknown, Steps: walk.steps}, nil
}
