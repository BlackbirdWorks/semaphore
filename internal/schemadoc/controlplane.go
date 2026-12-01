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
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const modulePath = "github.com/blackbirdworks/semaphore"

// Schema files of the files that a user writes in a bucket, in the order of the reference page.
const (
	FlagSetFileSchemaFile = "flagsetfile-schema.json"
	SegmentsSchemaFile    = "segments-schema.json"
)

// ControlPlaneSchemas returns the JSON Schemas of the files that a user writes besides the bootstrap file (the flag set
// file and the segments file), by file name. They are generated from the Go types of the flagsource and controlplane
// packages and the comments of their fields. root is the relative path from the working directory to the root of the
// repository.
func ControlPlaneSchemas(root string) (map[string][]byte, error) {
	reflector := &jsonschema.Reflector{FieldNameTag: "json"}
	// The comment map is keyed by the import path joined with the directory as given, so the base climbs as many
	// levels as the root does.
	base := modulePath + strings.Repeat("/_", strings.Count(filepath.ToSlash(root), ".."))

	err := reflector.AddGoComments(base, filepath.Join(root, "controlplane"))
	if err != nil {
		return nil, fmt.Errorf("read the comments of the controlplane package: %w", err)
	}

	err = reflector.AddGoComments(base, filepath.Join(root, "cmd", "relayproxy", "flagsource"))
	if err != nil {
		return nil, fmt.Errorf("read the comments of the flagsource package: %w", err)
	}

	out := map[string][]byte{}

	for file, spec := range map[string]struct {
		value any
		title string
	}{
		FlagSetFileSchemaFile: {&flagsource.SetFile{}, "Semaphore flag set file"},
		SegmentsSchemaFile:    {&controlplane.SegmentsDocument{}, "Semaphore segments file"},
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

// Documents returns the schemas of the reference page: the bootstrap file, the flag set file and the segments file.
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
			Title: "Flag set file",
			Intro: "A flag set file, YAML or JSON, written in a source of `flagSets.sources`. " +
				"File: `.schema/flagsetfile-schema.json`.",
			Schema: controlPlane[FlagSetFileSchemaFile],
		},
		{
			Title:  "Segments file",
			Intro:  "A segments file, named by a flag set file. File: `.schema/segments-schema.json`.",
			Schema: controlPlane[SegmentsSchemaFile],
		},
	}
}
