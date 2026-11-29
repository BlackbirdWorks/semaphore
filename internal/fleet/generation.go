package fleet

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// Object is a document to publish.
type Object struct {
	// Name is the name of the object in the manifest.
	Name string
	// Kind is controlplane.KindFlags or controlplane.KindFlagSets.
	Kind string
	// Body is the YAML document.
	Body []byte
}

// keyDate is the key of the date of a scheduled step.
const (
	keyDate      = "date"
	keyVariation = "variation"
)

// SetsObject is the name of the object that lists the flag sets.
const SetsObject = "sets"

// FlagsObject is the name of the flags object of a set.
func FlagsObject(set string) string { return "flags-" + set }

// Objects returns the documents of generation gen: the flag sets and the flags of each set, in name order.
func (f *Fleet) Objects(gen int) ([]Object, error) {
	sets := make([]controlplane.FlagSet, len(f.Sets))
	out := make([]Object, 0, 1+len(f.Sets))

	for i, set := range f.Sets {
		sets[i] = controlplane.FlagSet{
			Name:    set.Name,
			Sources: []string{FlagsObject(set.Name)},
			APIKeys: []string{set.APIKey},
		}
	}

	doc, err := controlplane.MarshalFlagSet(&controlplane.FlagSetDocument{FlagSets: sets})
	if err != nil {
		return nil, fmt.Errorf("encode the flag sets: %w", err)
	}

	out = append(out, Object{Name: SetsObject, Kind: controlplane.KindFlagSets, Body: doc})

	for _, set := range f.Sets {
		body, flagErr := set.flagsYAML(gen)
		if flagErr != nil {
			return nil, flagErr
		}

		out = append(out, Object{Name: FlagsObject(set.Name), Kind: controlplane.KindFlags, Body: body})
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

// Manifest returns the manifest of generation gen as a publisher writes it: one entry per object of Objects, stored
// under its content-addressed key below prefix on the connection, as the manifest generation number.
func (f *Fleet) Manifest(
	gen int, channel, connection, prefix string, number uint64, created *time.Time,
) ([]byte, error) {
	objects, err := f.Objects(gen)
	if err != nil {
		return nil, err
	}

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: channel,
		Generation: number, CreatedAt: created,
	}

	for i := range objects {
		sum := controlplane.ChecksumOf(objects[i].Body)

		key, keyErr := controlplane.ObjectKey(sum, controlplane.FormatYAML)
		if keyErr != nil {
			return nil, fmt.Errorf("name %s: %w", objects[i].Name, keyErr)
		}

		manifest.Objects = append(manifest.Objects, controlplane.ManifestObject{
			Name: objects[i].Name, Kind: objects[i].Kind, Connection: connection, Key: prefix + key,
			Format: controlplane.FormatYAML, Checksum: sum, Size: int64(len(objects[i].Body)),
		})
	}

	slices.SortFunc(manifest.Objects, func(a, b controlplane.ManifestObject) int {
		return compareStrings(a.Name, b.Name)
	})

	data, err := controlplane.MarshalManifest(manifest)
	if err != nil {
		return nil, fmt.Errorf("encode the manifest: %w", err)
	}

	return data, nil
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// Bootstrap returns the version 2 bootstrap file of the relay: the connection (the YAML mapping of the connection
// named "control", for example `{type: file, path: "/dir"}`) and the control plane that reads the manifest at key.
func Bootstrap(connection, manifestKey, channel string) string {
	return "version: 2\nconnections:\n  control: " + connection +
		"\ncontrolPlane:\n  connection: control\n  manifest: {key: " +
		strconv.Quote(
			manifestKey,
		) + ", channel: " + channel + ", jitter: 0}\n"
}
