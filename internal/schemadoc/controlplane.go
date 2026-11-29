package schemadoc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/invopop/jsonschema"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const modulePath = "github.com/blackbirdworks/semaphore"

// JSON Schema types of the API key schema.
const (
	jsonString = "string"
	jsonObject = "object"
)

// Control-plane schema files, in the order of the reference page.
const (
	ManifestSchemaFile = "manifest-schema.json"
	FlagSetSchemaFile  = "flagset-schema.json"
	SegmentsSchemaFile = "segments-schema.json"
)

// ControlPlaneSchemas returns the JSON Schemas of the control-plane documents, by file name. They are generated from
// the Go types of the controlplane package and the comments of their fields. root is the relative path from the
// working directory to the root of the repository.
func ControlPlaneSchemas(root string) (map[string][]byte, error) {
	reflector := &jsonschema.Reflector{FieldNameTag: "json", Mapper: keySchema}
	// The comment map is keyed by the import path joined with the directory as given, so the base climbs as many
	// levels as the root does.
	base := modulePath + strings.Repeat("/_", strings.Count(filepath.ToSlash(root), ".."))

	err := reflector.AddGoComments(base, filepath.Join(root, "controlplane"))
	if err != nil {
		return nil, fmt.Errorf("read the comments of the controlplane package: %w", err)
	}

	out := map[string][]byte{}

	for file, spec := range map[string]struct {
		value any
		title string
	}{
		ManifestSchemaFile: {&controlplane.Manifest{}, "Semaphore manifest"},
		FlagSetSchemaFile:  {&controlplane.FlagSetDocument{}, "Semaphore flag-set document"},
		SegmentsSchemaFile: {&controlplane.SegmentsDocument{}, "Semaphore segments document"},
	} {
		schema := reflector.Reflect(spec.value)
		schema.Title = spec.title

		raw, marshalErr := json.Marshal(schema)
		if marshalErr != nil {
			return nil, fmt.Errorf("marshal %s: %w", reflect.TypeOf(spec.value), marshalErr)
		}

		var indented bytes.Buffer

		err = json.Indent(&indented, raw, "", "    ")
		if err != nil {
			return nil, fmt.Errorf("indent %s: %w", file, err)
		}

		indented.WriteByte('\n')

		out[file] = indented.Bytes()
	}

	return out, nil
}

// keySchema describes an API key of a flag set, which is a string or an entry {id, sha256, expires}.
func keySchema(typ reflect.Type) *jsonschema.Schema {
	if typ != reflect.TypeFor[controlplane.APIKey]() {
		return nil
	}

	props := jsonschema.NewProperties()
	props.Set("id", &jsonschema.Schema{
		Type: jsonString, Pattern: `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`,
		Description: "Names the entry in logs and metrics. Unique within the flag set.",
	})
	props.Set("sha256", &jsonschema.Schema{
		Type: jsonString, Pattern: `^[0-9a-fA-F]{64}$`,
		Description: "Hexadecimal SHA-256 digest of the API key.",
	})
	props.Set("expires", &jsonschema.Schema{
		Type: jsonString, Format: "date-time",
		Description: "From this instant the entry is rejected. Optional.",
	})

	return &jsonschema.Schema{
		Description: "A plain key (any string), or an entry that holds the digest of the key.",
		OneOf: []*jsonschema.Schema{
			{Type: jsonString},
			{
				Type: jsonObject, Properties: props, Required: []string{"id", "sha256"},
				AdditionalProperties: jsonschema.FalseSchema,
			},
		},
	}
}

// reloadCell is the Reload cell of a bootstrap key: `live` when a reload applies it in place, `restart` when it waits
// for a restart. The table of the runtime decides.
func reloadCell(path string) string {
	rule, found := flagruntime.ReloadOf(path)

	switch {
	case !found && slices.ContainsFunc(flagruntime.Reloadabilities(), func(entry flagruntime.Reloadability) bool {
		return strings.HasPrefix(entry.Path, path+".")
	}):
		return "per key"
	case !found:
		return "unknown"
	case rule.Live:
		return "live"
	default:
		return "restart"
	}
}

// Documents returns the schemas of the reference page: the bootstrap file and the control-plane documents.
func Documents(bootstrapSchema []byte, controlPlane map[string][]byte) []Document {
	return []Document{
		{
			Title: "Bootstrap file",
			Intro: "The file of the relay proxy, `version: 2`. File: `.schema/bootstrap-schema.json`. " +
				"Reload says what a reload of the file does with the key: `live` applies it in place, `restart` keeps it " +
				"out until the next start and names it in `pendingRestart`.",
			Schema: bootstrapSchema,
			Reload: reloadCell,
		},
		{
			Title: "Manifest",
			Intro: "Document of kind `Manifest`, written last by `semaphore-cli publish`. " +
				"File: `.schema/manifest-schema.json`.",
			Schema: controlPlane[ManifestSchemaFile],
		},
		{
			Title:  "Flag-set document",
			Intro:  "Document of kind `FlagSet`. File: `.schema/flagset-schema.json`.",
			Schema: controlPlane[FlagSetSchemaFile],
		},
		{
			Title:  "Segments document",
			Intro:  "Document of kind `Segments`. File: `.schema/segments-schema.json`.",
			Schema: controlPlane[SegmentsSchemaFile],
		},
	}
}
