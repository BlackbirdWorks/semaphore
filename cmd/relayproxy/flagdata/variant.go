package flagdata

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/flagcheck"
)

// maxShown is the length of a text of a flag set file that an error repeats.
const maxShown = 40

// builtObj is a manifest object with its bytes.
type builtObj struct {
	obj      controlplane.ManifestObject
	body     []byte
	flagKeys []string
	flags    int
}

// variant is one version of a flag set: what a generation serves for one flag set file.
type variant struct {
	doc  *controlplane.FlagSetDocument
	name string
	// keys are the API keys; flagKeys are the flag keys the flag set defines, filled for a public flag set only.
	keys     []string
	flagKeys []string
	objs     []builtObj
	// restored tells that the version came back from the cache directory: it stands in for a file that cannot be
	// read, and is never what a readable file falls back to when it loses a claim.
	restored bool
}

// checked is what the validation said of one flag file or segments file.
type checked struct {
	err      error
	flagKeys []string
	flags    int
}

// shown is a text of a flag set file as an error may repeat it: control characters gone, cut short, quoted.
func shown(text string) string {
	clean := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || !unicode.IsPrint(r) {
			return -1
		}

		return r
	}, text)

	runes := []rune(clean)
	if len(runes) > maxShown {
		return fmt.Sprintf("%q...", string(runes[:maxShown]))
	}

	return fmt.Sprintf("%q", clean)
}

// check validates one flag or segments file as the publisher did, and keeps the answer for the content: the same
// bytes are validated once however many flag set files name them.
func (c *Consumer) check(file *flagsource.File, format string, sum controlplane.Checksum) *checked {
	key := string(file.Kind) + "\x00" + format + "\x00" + sum.Value
	c.used[key] = struct{}{}

	if got, ok := c.checks[key]; ok {
		return got
	}

	got := validateFile(file, format)
	c.checks[key] = got

	return got
}

// validateFile runs what the publisher runs on one flag or segments document. The error it keeps says what is wrong
// and where, never a value: a flag set file can name any object the relay can read.
func validateFile(file *flagsource.File, format string) *checked {
	kind := string(file.Kind)
	probe := &controlplane.ManifestObject{Kind: kind, Format: format}

	_, _, err := controlplane.ValidateObject(probe, file.Bytes)

	if err == nil && kind == controlplane.KindFlags && format != controlplane.FormatTOML {
		err = flagcheck.Check(file.Bytes, format)
	}

	if err != nil {
		return &checked{err: redact(err)}
	}

	got := &checked{}

	if kind == controlplane.KindFlags && format != controlplane.FormatTOML {
		flags, _, decodeErr := controlplane.UnmarshalFlags(file.Bytes, format)
		if decodeErr == nil {
			got.flags = len(flags)
			got.flagKeys = slices.Sorted(maps.Keys(flags))
		}
	}

	return got
}

// redact turns the error of a decoder or of a validation into text that holds no value and no name from the object:
// its class, and the line when the decoder gives one.
func redact(err error) error {
	if decode, ok := errors.AsType[*controlplane.DecodeError](err); ok {
		if decode.Line > 0 {
			return problemf("the object is not a valid document: decode error at line %d", decode.Line)
		}

		return problemf("the object is not a valid document: decode error")
	}

	if valid, ok := errors.AsType[*controlplane.ValidationError](err); ok {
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

// variantOf builds what the content of a Set event would serve, and validates it as the publisher does. The error says
// why the flag set file is not usable, never a value.
func (c *Consumer) variantOf(event *flagsource.Event) (*variant, error) {
	file, err := flagsource.DecodeSetFile(event.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	name := cmp.Or(file.Name, strings.TrimSuffix(path.Base(event.Set.Key), path.Ext(event.Set.Key)))
	if !nameRE.MatchString(name) {
		return nil, problemf("the flag set name %s does not match ^[a-z][a-z0-9-]{0,62}$", shown(name))
	}

	if name == flagsource.DefaultFlagSetName && event.Set != flagsource.BootstrapRef() {
		return nil, problemf("the flag set name %q is the one of the flags section of the bootstrap file",
			flagsource.DefaultFlagSetName)
	}

	vari := &variant{name: name, keys: slices.Clone(file.APIKeys)}
	set := controlplane.FlagSet{Name: name, APIKeys: slices.Clone(file.APIKeys)}

	for i := range event.Files {
		item := &event.Files[i]

		format, ok := flagsource.FormatOf(item.Ref.Key, string(item.Kind))
		if !ok {
			return nil, problemf("%s %s: the extension of the key is not usable", item.Kind, item.Ref)
		}

		sum := controlplane.ChecksumOf(item.Bytes)

		got := c.check(item, format, sum)
		if got.err != nil {
			return nil, fmt.Errorf("%s %s: %w", item.Kind, item.Ref, got.err)
		}

		into := &set.Sources
		if item.Kind == flagsource.FileSegments {
			into = &set.SegmentSources
		}

		objName := objectName(string(item.Kind), item.Ref.Connection, item.Ref.Key, sum.Value)
		if slices.Contains(*into, objName) {
			continue
		}

		*into = append(*into, objName)
		vari.objs = append(vari.objs, builtObj{
			obj: controlplane.ManifestObject{
				Name:       objName,
				Kind:       string(item.Kind),
				Connection: item.Ref.Connection,
				Key:        item.Ref.Key,
				Format:     format,
				Checksum:   sum,
				Size:       int64(len(item.Bytes)),
			},
			body: item.Bytes, flags: got.flags, flagKeys: got.flagKeys,
		})
	}

	return c.finish(vari, &set, event.Set)
}

// finish adds the document of the flag set to the variant and validates the whole.
func (*Consumer) finish(vari *variant, set *controlplane.FlagSet, origin flagsource.Ref) (*variant, error) {
	if len(vari.keys) == 0 {
		for i := range vari.objs {
			vari.flagKeys = append(vari.flagKeys, vari.objs[i].flagKeys...)
		}
	}

	vari.doc = &controlplane.FlagSetDocument{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindFlagSet,
		FlagSets: []controlplane.FlagSet{*set},
	}

	body, err := controlplane.MarshalFlagSet(vari.doc)
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	sum := controlplane.ChecksumOf(body)
	id := setObjectName(origin.String())
	key := "flagsets/" + strings.TrimPrefix(id, "s-") + ".yaml"
	vari.objs = append(vari.objs, builtObj{
		obj: controlplane.ManifestObject{
			Name: id, Kind: controlplane.KindFlagSets, Connection: VirtualConnection, Key: key,
			Format: controlplane.FormatYAML, Checksum: sum, Size: int64(len(body)),
		},
		body: body,
	})

	err = controlplane.ValidateFlagSetDocuments([]*controlplane.FlagSetDocument{vari.doc}, manifestOf(vari.objs))
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	return vari, nil
}

func manifestOf(objs []builtObj) *controlplane.Manifest {
	manifest := &controlplane.Manifest{Objects: make([]controlplane.ManifestObject, len(objs))}
	for i := range objs {
		manifest.Objects[i] = objs[i].obj
	}

	return manifest
}

// problemf is a problem of the content of a flag set file, in the words of the change source.
func problemf(format string, args ...any) error {
	return fmt.Errorf("%w", flagsource.Problemf(format, args...))
}
