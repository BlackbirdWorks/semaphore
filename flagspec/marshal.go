package flagspec

import (
	"cmp"
	"reflect"
)

const yamlIndent = 2

// Marshal writes m as deterministic YAML. An empty APIVersion or Kind is filled in; any other value
// than the current one is an error. m is not changed and not validated.
func Marshal(m *Document) ([]byte, error) {
	doc, err := headedManifest(m)
	if err != nil {
		return nil, err
	}

	return marshalDoc(doc)
}

// MarshalFlagSet writes d as deterministic YAML. See Marshal for the header rules.
func MarshalFlagSet(d *FlagSetFile) ([]byte, error) {
	doc, err := headedFlagSet(d)
	if err != nil {
		return nil, err
	}

	return marshalDoc(doc)
}

func marshalDoc(value any) ([]byte, error) {
	root, err := encoder{}.encode("", reflect.ValueOf(value))
	if err != nil {
		return nil, err
	}

	return writeYAML(root)
}

// headedManifest returns a copy of m with the header filled in.
func headedManifest(m *Document) (*Document, error) {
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
func headedFlagSet(d *FlagSetFile) (*FlagSetFile, error) {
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
