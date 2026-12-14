package schemadoc

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/invopop/jsonschema"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/utctime"
)

const modulePath = "github.com/blackbirdworks/semaphore"

// Schema files of the files that a user writes in a bucket, in the order of the reference page.
const (
	FlagSetFileSchemaFile = "flagsetfile-schema.json"
	SegmentsSchemaFile    = "segments-schema.json"
)

// schemaBase starts the stable $id of a schema: the published file, not the Go package path the generator would derive
// (that one changes when a package moves).
const schemaBase = "https://github.com/BlackbirdWorks/semaphore/blob/main/.schema/"

// DateSchema describes a utctime.Time as the string it is written as: a date, or a date and time, with a zone or
// without (UTC). It has no "date-time" format, which would make an editor refuse a date without a zone. It is the
// mapper of every schema of a file with dates.
func DateSchema(typ reflect.Type) *jsonschema.Schema {
	if typ != reflect.TypeFor[utctime.Time]() {
		return nil
	}

	return &jsonschema.Schema{
		Type:        "string",
		Pattern:     utctime.Pattern,
		Description: "A date or date-time in RFC 3339 form. Without a time zone it is UTC.",
		Examples:    []any{"2030-01-01T12:00:00Z", "2030-01-01T12:00:00", "2030-01-01"},
	}
}

// durationSchema describes a flagspec.Duration as the string it is written as.
func durationSchema(typ reflect.Type) *jsonschema.Schema {
	if typ != reflect.TypeFor[flagspec.Duration]() {
		return nil
	}

	return &jsonschema.Schema{Type: "string", Pattern: flagspec.DurationPattern}
}

// FlagspecSchemas returns the JSON Schemas of the files that a user writes besides the bootstrap file (the flag set
// file and the segments file), by file name. They are generated from the Go types of the flagsource and flagspec
// packages and the comments of their fields. root is the relative path from the working directory to the root of the
// repository.
func FlagspecSchemas(root string) (map[string][]byte, error) {
	reflector := &jsonschema.Reflector{FieldNameTag: "json", Mapper: func(typ reflect.Type) *jsonschema.Schema {
		if schema := DateSchema(typ); schema != nil {
			return schema
		}

		return durationSchema(typ)
	}}
	// The comment map is keyed by the import path joined with the directory as given, so the base climbs as many
	// levels as the root does.
	base := modulePath + strings.Repeat("/_", strings.Count(filepath.ToSlash(root), ".."))

	err := reflector.AddGoComments(base, filepath.Join(root, "flagspec"))
	if err != nil {
		return nil, fmt.Errorf("read the comments of the flagspec package: %w", err)
	}

	err = reflector.AddGoComments(base, filepath.Join(root, "internal", "relay", "flagsource"))
	if err != nil {
		return nil, fmt.Errorf("read the comments of the flagsource package: %w", err)
	}

	out := map[string][]byte{}

	for file, spec := range map[string]struct {
		value any
		title string
	}{
		FlagSetFileSchemaFile: {&flagsource.SetFile{}, "Semaphore flag set file"},
		SegmentsSchemaFile:    {&flagspec.SegmentsDocument{}, "Semaphore segments file"},
	} {
		schema := reflector.Reflect(spec.value)
		schema.Title = spec.title
		schema.ID = jsonschema.ID(schemaBase + file)

		indented, marshalErr := jsonv2.Marshal(schema, jsonkit.Indented("    "))
		if marshalErr != nil {
			return nil, fmt.Errorf("marshal %s: %w", reflect.TypeOf(spec.value), marshalErr)
		}

		out[file] = append(indented, '\n')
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
func Documents(bootstrapSchema []byte, flagspecSchemas map[string][]byte) []Document {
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
			Schema: flagspecSchemas[FlagSetFileSchemaFile],
		},
		{
			Title:  "Segments file",
			Intro:  "A segments file, named by a flag set file. File: `.schema/segments-schema.json`.",
			Schema: flagspecSchemas[SegmentsSchemaFile],
		},
	}
}
