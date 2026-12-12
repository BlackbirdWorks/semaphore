package dto

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// maxNamedFlags is the number of flags with an error that a message of a YAML file names; the others are counted.
const maxNamedFlags = 5

// NameYAMLFlags is err, the failure to decode the YAML document doc into flags, with each message of it that belongs to
// one flag prefixed by that flag, as a JSON or TOML file names the flag of its failure. A message belongs to a flag
// when its line is inside the lines of the top-level node of that flag: from the line of its key to the line before
// the next key. A message with a line inside the node of an anchor that a flag uses belongs to the key that holds the
// anchor. A message that no single flag owns (a key that the file repeats, a message with no line, a file with a
// top-level merge key, a failure that is no type error) is left as it is: it says which key it is about.
//
// The flags are named in the order of the file, the first five of them, with the number of the others at the end. The
// result is made of the error and the position of the messages alone, so the same file gives the same text on every
// path that reads it. err stays reachable with [errors.As] as a [yaml.TypeError]. doc may be nil.
func NameYAMLFlags(doc *yaml.Node, err error) error {
	if doc == nil {
		return err
	}

	top := doc
	if top.Kind == yaml.DocumentNode && len(top.Content) == 1 {
		top = top.Content[0]
	}

	if top.Kind != yaml.MappingNode {
		return err
	}

	typeErr, isType := errors.AsType[*yaml.TypeError](err)
	if !isType {
		return nameByDecode(top, err)
	}

	owners := newFlagOwners(top)
	if owners == nil {
		return err
	}

	named := make([]namedMessage, len(typeErr.Errors))
	flags := map[int]struct{}{}

	for i, msg := range typeErr.Errors {
		named[i] = namedMessage{text: msg, owner: owners.of(msg)}
		if named[i].owner >= 0 {
			flags[named[i].owner] = struct{}{}
		}
	}

	if len(flags) == 0 {
		return err
	}

	return &yaml.TypeError{Errors: owners.render(named, flags)}
}

// namedMessage is a message of a YAML failure and the index of its flag in the top-level mapping, or -1.
type namedMessage struct {
	text  string
	owner int
}

// flagOwners holds the lines of the top-level node of each flag of a mapping.
type flagOwners struct {
	// repeated holds the lines of the keys that come again in the mapping.
	repeated map[int]struct{}
	keys     []*yaml.Node
}

// newFlagOwners reads the keys of the top-level mapping. It is nil when a key is a merge key: the keys that a merge
// brings are not in the file.
func newFlagOwners(top *yaml.Node) *flagOwners {
	owners := &flagOwners{repeated: map[int]struct{}{}}
	seen := map[string]struct{}{}

	for i := 0; i+1 < len(top.Content); i += 2 {
		key := top.Content[i]
		if key.Tag == "!!merge" {
			return nil
		}

		if _, dup := seen[key.Value]; dup {
			owners.repeated[key.Line] = struct{}{}
		}

		seen[key.Value] = struct{}{}

		owners.keys = append(owners.keys, key)
	}

	return owners
}

// of is the index of the flag that owns the message, or -1.
func (o *flagOwners) of(msg string) int {
	line, rest, ok := messageLine(msg)
	if !ok {
		return -1
	}

	if _, dup := o.repeated[line]; dup && strings.Contains(rest, " already defined at line ") {
		return -1
	}

	// the owner is the last key that starts on or before the line
	index, found := slices.BinarySearchFunc(o.keys, line, func(key *yaml.Node, line int) int {
		return key.Line - line
	})
	if !found {
		index--
	} else {
		// keys on one line: the last of them holds the line
		for index+1 < len(o.keys) && o.keys[index+1].Line == line {
			index++
		}
	}

	return index
}

// nameByDecode names the flag of a failure that has no line (a time that does not parse, say): the first flag in the
// order of the file that fails alone with the very same message. A failure that no flag gives alone is err as it is.
func nameByDecode(top *yaml.Node, err error) error {
	for i := 0; i+1 < len(top.Content); i += 2 {
		if top.Content[i].Tag == "!!merge" {
			return err
		}
	}

	for i := 0; i+1 < len(top.Content); i += 2 {
		var flag DTO

		one := top.Content[i+1].Decode(&flag)
		if one != nil && one.Error() == err.Error() {
			return NamedFlagError(top.Content[i].Value, err)
		}
	}

	return err
}

// messageLine splits "line N: text" of a YAML library message.
func messageLine(msg string) (int, string, bool) {
	after, found := strings.CutPrefix(msg, "line ")
	if !found {
		return 0, "", false
	}

	number, rest, found := strings.Cut(after, ": ")
	if !found {
		return 0, "", false
	}

	line, err := strconv.Atoi(number)

	return line, rest, err == nil
}

// render lists the messages of the first flags of the file, each with its flag, and the number of the other flags.
func (o *flagOwners) render(msgs []namedMessage, flags map[int]struct{}) []string {
	order := make([]int, 0, len(flags))
	for index := range flags {
		order = append(order, index)
	}

	slices.Sort(order)

	shown := map[int]struct{}{}
	for _, index := range order[:min(len(order), maxNamedFlags)] {
		shown[index] = struct{}{}
	}

	out := make([]string, 0, len(msgs)+1)

	for i := range msgs {
		if msgs[i].owner < 0 {
			out = append(out, msgs[i].text)

			continue
		}

		if _, ok := shown[msgs[i].owner]; ok {
			out = append(out, fmt.Sprintf("%s: %s", flagLabel(o.keys[msgs[i].owner].Value), msgs[i].text))
		}
	}

	if more := len(order) - len(shown); more > 0 {
		out = append(out, fmt.Sprintf("and %d more", more))
	}

	return out
}
