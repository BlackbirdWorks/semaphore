package schemagen

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"

	"github.com/alecthomas/kong"
	"github.com/invopop/jsonschema"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/schemadoc"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/atomicfile"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// outputMode is the mode of the files that the command writes.
const outputMode fs.FileMode = 0o600

// helpWidth is the width of the help text, so that it does not depend on the terminal.
const helpWidth = 100

// ErrEmptyLocation is the error of a --schema-location that is given empty.
var ErrEmptyLocation = errors.New("schema-location is required")

// Config is what the command writes and where.
type Config struct {
	// WriteFile writes a file of the output; nil replaces the file atomically (see [atomicfile.Write]).
	WriteFile func(path string, data []byte, perm fs.FileMode) error `kong:"-"`
	// SchemaLocation is where the flag file schema is written. It is required.
	SchemaLocation string `help:"Location where the schema will be saved." name:"schema-location" required:"true"`
	// BootstrapSchemaLocation is where the bootstrap file schema is written, when given.
	BootstrapSchemaLocation string `help:"Where the bootstrap schema is saved, if given." name:"bootstrap-schema-location"`
	// FlagspecSchemaDir is the directory of the schemas of the flag set and segments files, when given. It needs
	// BootstrapSchemaLocation.
	FlagspecSchemaDir string `help:"Directory of the user file schemas." name:"flagspec-schema-dir"`
	// ReferenceLocation is where the Markdown schema reference is written, when given. It needs FlagspecSchemaDir.
	ReferenceLocation string `help:"Location of the schema reference page." name:"reference-location"`
	// Root is the path from the working directory to the root of the repository, where the Go sources are read for
	// the comments of the flagspec schemas. The command line leaves it at ".".
	Root string `kong:"-"`
}

func (c *Config) write(path string, data []byte) error {
	write := c.WriteFile
	if write == nil {
		write = atomicfile.Write
	}

	return write(path, data, outputMode)
}

// Main runs the command and returns the exit code of the process: 0, or 1 after an error printed on stderr.
func Main(args []string, stdout, stderr io.Writer) int {
	err := Run(args, stdout, stderr)
	if err == nil {
		return 0
	}

	errlog.Debug(context.Background(), "Fprintln", errlog.Err(fmt.Fprintln(stderr, err)))

	return 1
}

// Run parses the command line and writes the files. A help request prints the help on stdout and returns nil.
func Run(args []string, stdout, stderr io.Writer) error {
	cfg := Config{Root: "."}
	helped := false

	parser, err := kong.New(&cfg,
		kong.Name("jsonschema-generator"),
		kong.Description("Generates the JSON schemas of the relay and the schema reference page."),
		kong.Writers(stdout, stderr),
		kong.ConfigureHelp(kong.HelpOptions{WrapUpperBound: helpWidth}),
		kong.Exit(func(int) { helped = true }),
	)
	if err != nil {
		return fmt.Errorf("impossible to build the command line parser: %w", err)
	}

	_, err = parser.Parse(args)

	if helped {
		return nil
	}

	if err != nil {
		return fmt.Errorf("impossible to parse command line parameters: %w", err)
	}

	return Generate(&cfg, stdout, stderr)
}

// Generate writes the files that cfg asks for. It prints what it writes: the path of the flag file schema on stdout,
// the others as log lines on stderr.
func Generate(cfg *Config, stdout, stderr io.Writer) error {
	if cfg.SchemaLocation == "" {
		return ErrEmptyLocation
	}

	reflected := (&jsonschema.Reflector{Mapper: schemadoc.DateSchema}).Reflect(map[string]dto.DTO{})
	dropStepOnlyKeys(reflected)

	jsonSchema, err := reflected.MarshalJSON()
	if err != nil {
		return fmt.Errorf("impossible to parse jsonschema: %w", err)
	}

	pretty, err := prettyString(jsonSchema)
	if err != nil {
		return fmt.Errorf("impossible to prettify jsonschema: %w", err)
	}

	errlog.Debug(context.Background(), "Fprintln", errlog.Err(fmt.Fprintln(stdout, "Writing jsonschema to", cfg.SchemaLocation)))

	err = cfg.write(cfg.SchemaLocation, pretty)
	if err != nil {
		return fmt.Errorf("impossible to write jsonschema file to %s: %w", cfg.SchemaLocation, err)
	}

	if cfg.BootstrapSchemaLocation == "" {
		return nil
	}

	bootstrapSchema, err := bootstrap.JSONSchema()
	if err != nil {
		return fmt.Errorf("impossible to generate the bootstrap jsonschema: %w", err)
	}

	logger := slogkit.NewTextLogger(stderr, slog.LevelInfo)
	logger.LogAttrs(
		context.Background(),
		slog.LevelInfo,
		"Writing bootstrap jsonschema",
		slog.String("path", cfg.BootstrapSchemaLocation),
	)

	err = cfg.write(cfg.BootstrapSchemaLocation, bootstrapSchema)
	if err != nil {
		return fmt.Errorf("impossible to write jsonschema file to %s: %w", cfg.BootstrapSchemaLocation, err)
	}

	if cfg.FlagspecSchemaDir == "" {
		return nil
	}

	return writeFlagspec(logger, cfg, bootstrapSchema)
}

// stepIgnoredKeys are the keys of a flag that a scheduled step embeds but cannot change: the schema does not offer them
// in a step, and the validation of the flag refuses them there.
func stepIgnoredKeys() []string { return []string{"spanAttributes"} }

// dropStepOnlyKeys removes the keys that a scheduled step cannot change from the definition of the step.
func dropStepOnlyKeys(schema *jsonschema.Schema) {
	step := schema.Definitions["ScheduledStep"]
	if step == nil || step.Properties == nil {
		return
	}

	for _, key := range stepIgnoredKeys() {
		step.Properties.Delete(key)
	}
}

// prettyString indents the JSON.
func prettyString(raw []byte) ([]byte, error) {
	pretty := jsontext.Value(bytes.Clone(raw))

	err := pretty.Indent(
		jsontext.WithIndent("    "),
		jsontext.PreserveRawStrings(true),
		jsontext.EscapeForHTML(true),
		jsontext.EscapeForJS(true),
	)
	if err != nil {
		return nil, fmt.Errorf("indent: %w", err)
	}

	return pretty, nil
}

// writeFlagspec writes the schemas of the flag set file and the segments file into the directory of cfg and, when
// the reference location is given, the Markdown schema reference.
func writeFlagspec(logger *slog.Logger, cfg *Config, bootstrapSchema []byte) error {
	userSchemas, err := schemadoc.FlagspecSchemas(cfg.Root)
	if err != nil {
		return fmt.Errorf("generate the jsonschema of a file of the users: %w", err)
	}

	// the files are written in the order of their names, so that two runs write and log in the same order
	for _, name := range slices.Sorted(maps.Keys(userSchemas)) {
		path := filepath.Join(cfg.FlagspecSchemaDir, name)
		logger.LogAttrs(
			context.Background(),
			slog.LevelInfo,
			"Writing jsonschema of a file of the user",
			slog.String("path", path),
		)

		err = cfg.write(path, userSchemas[name])
		if err != nil {
			return fmt.Errorf("write jsonschema file to %s: %w", path, err)
		}
	}

	if cfg.ReferenceLocation == "" {
		return nil
	}

	reference, err := schemadoc.Render(schemadoc.Documents(bootstrapSchema, userSchemas))
	if err != nil {
		return fmt.Errorf("render the schema reference: %w", err)
	}

	logger.LogAttrs(
		context.Background(),
		slog.LevelInfo,
		"Writing schema reference",
		slog.String("path", cfg.ReferenceLocation),
	)

	err = cfg.write(cfg.ReferenceLocation, reference)
	if err != nil {
		return fmt.Errorf("write the schema reference to %s: %w", cfg.ReferenceLocation, err)
	}

	return nil
}
