package manifest

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest/internal/logcapture"
	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest/model"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/internal/flagmanifest"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
	"github.com/blackbirdworks/semaphore/pkgs/atomicfile"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// outputMode is the mode of the manifest file.
const outputMode fs.FileMode = 0o600

var (
	errFlagManifestDestinationIs = errors.New("--flag_manifest_destination is mandatory")
)

// Manifest is the flag manifest generated from a configuration file.
type Manifest struct {
	dtos map[string]dto.DTO
	// writeFile writes the manifest, atomically.
	writeFile               func(path string, data []byte, perm fs.FileMode) error
	flagManifestDestination string
}

// Seams are the parts of the generator that a caller can replace; the zero value is the real machine.
type Seams struct {
	// ReadFile reads the flag file; nil reads the files of the machine.
	ReadFile func(name string) ([]byte, error)
	// WriteFile writes the manifest; nil replaces the file atomically (see [atomicfile.Write]).
	WriteFile func(path string, data []byte, perm fs.FileMode) error
	// Warner receives the use of a legacy file name; nil is the warner of the command line.
	Warner *legacy.Warner
}

// NewManifest builds the flag manifest of the flags in configFile.
func NewManifest(ctx context.Context, configFile, configFormat, flagManifestDestination string) (Manifest, error) {
	return NewManifestWith(ctx, Seams{}, configFile, configFormat, flagManifestDestination)
}

// NewManifestWith is [NewManifest] with the seams of the generator.
func NewManifestWith(
	ctx context.Context, seams Seams, configFile, configFormat, flagManifestDestination string,
) (Manifest, error) {
	if flagManifestDestination == "" {
		return Manifest{}, errFlagManifestDestinationIs
	}

	warner := seams.Warner
	if warner == nil {
		warner = helper.LegacyWarner(ctx)
	}

	flagDTOs, err := flagfile.Reader{ReadFile: seams.ReadFile, Warner: warner}.Load(
		configFile,
		configFormat,
		flagfile.DefaultLocations(),
	)
	if err != nil {
		return Manifest{}, fmt.Errorf("loading the configuration of the manifest: %w", err)
	}

	return Manifest{
		dtos:                    flagDTOs,
		writeFile:               seams.WriteFile,
		flagManifestDestination: flagManifestDestination,
	}, nil
}

// Generate the manifest file.
func (m *Manifest) Generate(ctx context.Context) (helper.Output, error) {
	var captured []logcapture.Record

	flags := make(map[string]flagdef.InternalFlag)
	for k, v := range m.dtos {
		flags[k] = dto.ConvertDtoToInternalFlag(&v)
	}

	output := helper.Output{}

	definitions, err := flagmanifest.GenerateDefinitionFromInternalFlags(
		logctx.With(ctx, slog.New(logcapture.New(&captured))), flags)
	for _, rec := range captured {
		output.Add(rec.Message, slogLevelToOutputLevel(rec.Level))
	}

	if err != nil {
		return output, fmt.Errorf("generating the definitions of the manifest: %w", err)
	}

	flagManifest := model.FlagManifest{
		Flags: definitions,
	}

	definitionsJSON, err := m.toJSON(flagManifest)
	if err != nil {
		return output, err
	}
	// if we have a destination we write the JSON in the file
	err = m.storeManifest(definitionsJSON)
	if err != nil {
		return output, err
	}

	return output.Add("🎉 Manifest has been created", helper.StatusLevel), nil
}

// toJSON will convert the definitions to a JSON string.
func (*Manifest) toJSON(flagManifest model.FlagManifest) (string, error) {
	definitionsJSON, err := jsonv2.Marshal(flagManifest, jsonkit.Indented("  "))
	if err != nil {
		return "", fmt.Errorf("encoding the flag manifest: %w", err)
	}

	return string(definitionsJSON), nil
}

func (m *Manifest) storeManifest(definitionsJSON string) error {
	write := m.writeFile
	if write == nil {
		write = atomicfile.Write
	}

	err := write(m.flagManifestDestination, []byte(definitionsJSON), outputMode)
	if err != nil {
		return fmt.Errorf("writing the flag manifest: %w", err)
	}

	return nil
}

// slogLevelToOutputLevel maps an error to the error level; the manifest generator logs nothing but warnings and
// errors.
func slogLevelToOutputLevel(level slog.Level) helper.Level {
	if level >= slog.LevelError {
		return helper.ErrorLevel
	}

	return helper.WarnLevel
}
