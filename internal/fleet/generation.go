package fleet

import (
	"fmt"
	"maps"
	"strconv"

	"gopkg.in/yaml.v3"
)

// File is a file of the store of a generation: a flag file or a flag set file.
type File struct {
	// Key is the key of the file in the store.
	Key string
	// Body is the YAML document.
	Body []byte
}

// keyDate is the key of the date of a scheduled step.
const (
	keyDate      = "date"
	keyVariation = "variation"
)

// The prefixes of the keys of the files of the store.
const (
	// FlagSetsPrefix is the prefix of the flag set files: the source of the bootstrap file.
	FlagSetsPrefix = "flagsets/"
	// FlagsPrefix is the prefix of the flag files.
	FlagsPrefix = "flags/"
)

// FlagsKey is the key of the flag file of a set.
func FlagsKey(set string) string { return FlagsPrefix + set + ".yaml" }

// FlagSetKey is the key of the flag set file of a set.
func FlagSetKey(set string) string { return FlagSetsPrefix + set + ".yaml" }

// filesPerSet is the number of files of a flag set: its flag file and its flag set file.
const filesPerSet = 2

// Files returns the files of generation gen: the flag set file and the flag file of each set, in name order.
func (f *Fleet) Files(gen int) ([]File, error) {
	out := make([]File, 0, filesPerSet*len(f.Sets))

	for _, set := range f.Sets {
		body, err := set.flagsYAML(gen)
		if err != nil {
			return nil, err
		}

		setFile := "name: " + set.Name + "\napiKeys: [" + strconv.Quote(set.APIKey) + "]\nflags:\n  - {key: " +
			FlagsKey(set.Name) + "}\n"

		out = append(
			out,
			File{Key: FlagsKey(set.Name), Body: body},
			File{Key: FlagSetKey(set.Name), Body: []byte(setFile)},
		)
	}

	return out, nil
}

// flagsYAML is the flag file of the set in generation gen.
func (s *Set) flagsYAML(gen int) ([]byte, error) {
	doc := make(map[string]any, len(s.Flags))
	for _, flag := range s.Flags {
		doc[flag.Key] = flag.Def(gen).document(s.track)
	}

	body, err := yaml.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("encode the flags of %s: %w", s.Name, err)
	}

	return body, nil
}

func (d *Def) document(track bool) map[string]any {
	vars := make(map[string]any, len(d.Variations))
	for _, v := range d.Variations {
		vars[v.Name] = v.Value
	}

	doc := map[string]any{"variations": vars, "trackEvents": track, "defaultRule": d.defaultRule()}

	if len(d.Rules) > 0 {
		rules := make([]any, len(d.Rules))

		for i := range d.Rules {
			r := &d.Rules[i]
			rule := map[string]any{"name": r.Name, "query": r.Query()}
			putChoice(rule, r.Variation, r.Split)
			rules[i] = rule
		}

		doc["targeting"] = rules
	}

	if len(d.Steps) > 0 {
		steps := make([]any, len(d.Steps))
		for i, s := range d.Steps {
			steps[i] = map[string]any{keyDate: s.At, "defaultRule": map[string]any{keyVariation: s.Default}}
		}

		doc["scheduledRollout"] = steps
	}

	if d.Window != nil {
		doc["experimentation"] = map[string]any{"start": d.Window.Start, "end": d.Window.End}
	}

	return doc
}

func putChoice(rule map[string]any, variation string, split map[string]float64) {
	if split != nil {
		rule["percentage"] = maps.Clone(split)

		return
	}

	rule[keyVariation] = variation
}

func (d *Def) defaultRule() map[string]any {
	rule := map[string]any{"name": "default"}

	if d.Ramp != nil {
		rule["progressiveRollout"] = map[string]any{
			"initial": map[string]any{
				keyVariation: d.Ramp.Initial,
				"percentage": d.Ramp.InitialPct,
				keyDate:      d.Ramp.InitialAt,
			},
			"end": map[string]any{keyVariation: d.Ramp.End, "percentage": d.Ramp.EndPct, keyDate: d.Ramp.EndAt},
		}

		return rule
	}

	putChoice(rule, d.Default, d.Split)

	return rule
}

// Bootstrap returns the version 2 bootstrap file of the relay: the connection (the YAML mapping of the connection
// named "control", for example `{type: file, path: "/dir"}`) and the flag set files below [FlagSetsPrefix].
func Bootstrap(connection string) string {
	return "version: 2\nconnections:\n  control: " + connection +
		"\nflagSets:\n  jitter: 0\n  sources:\n    - {connection: control, prefix: " + FlagSetsPrefix + "}\n"
}
