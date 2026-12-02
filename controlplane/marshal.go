package controlplane

import (
	"cmp"
	"reflect"
)

const yamlIndent = 2

// MarshalManifest writes m as deterministic YAML. An empty APIVersion or Kind is filled in; any other value
// than the current one is an error. m is not changed and not validated.
func MarshalManifest(m *Manifest) ([]byte, error) {
	doc, err := headedManifest(m)
	if err != nil {
		return nil, err
	}

	return marshal(doc)
}

// MarshalFlagSet writes d as deterministic YAML. See MarshalManifest for the header rules.
func MarshalFlagSet(d *FlagSetDocument) ([]byte, error) {
	doc, err := headedFlagSet(d)
	if err != nil {
		return nil, err
	}

	return marshal(doc)
}

func marshal(value any) ([]byte, error) {
	root, err := encoder{}.encode("", reflect.ValueOf(value))
	if err != nil {
		return nil, err
	}

	return writeYAML(root)
}

// headedManifest returns a copy of m with the header filled in.
func headedManifest(m *Manifest) (*Manifest, error) {
	if m == nil {
		return nil, ErrNilDocument
	}

	manifest := *m

	err := fillHeader(&manifest.APIVersion, &manifest.Kind, DocumentKindManifest)
	if err != nil {
		return nil, err
	}

	return &manifest, nil
}

// headedFlagSet returns a copy of d with the header filled in.
func headedFlagSet(d *FlagSetDocument) (*FlagSetDocument, error) {
	if d == nil {
		return nil, ErrNilDocument
	}

	doc := *d

	err := fillHeader(&doc.APIVersion, &doc.Kind, DocumentKindFlagSet)
	if err != nil {
		return nil, err
	}

	return &doc, nil
}

func fillHeader(apiVersion, kind *string, wantKind string) error {
	*apiVersion = cmp.Or(*apiVersion, APIVersion)
	*kind = cmp.Or(*kind, wantKind)

	return checkHeader(*apiVersion, *kind, wantKind)
}
