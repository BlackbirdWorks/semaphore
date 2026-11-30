package manifest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/blackbirdworks/semaphore/cmd/cli/generate/manifest/model"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	confighelper "github.com/blackbirdworks/semaphore/cmdhelpers/configfile"
	"github.com/blackbirdworks/semaphore/cmdhelpers/manifest"
	"github.com/blackbirdworks/semaphore/model/dto"
	dtocore "github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

var (
	errFlagManifestDestinationIs = errors.New("--flag_manifest_destination is mandatory")
)

// Manifest is the flag manifest generated from a configuration file.
type Manifest struct {
	dtos                    map[string]dto.DTO
	flagManifestDestination string
}

// NewManifest builds the flag manifest of the flags in configFile.
func NewManifest(configFile, configFormat, flagManifestDestination string) (Manifest, error) {
	if flagManifestDestination == "" {
		return Manifest{}, errFlagManifestDestinationIs
	}

	flagDTOs, err := confighelper.LoadConfigFile(
		configFile,
		configFormat,
		confighelper.DefaultLocations(),
		helper.LegacyWarner(),
	)
	if err != nil {
		return Manifest{}, fmt.Errorf("loading the configuration of the manifest: %w", err)
	}

	return Manifest{
		dtos:                    flagDTOs,
		flagManifestDestination: flagManifestDestination,
	}, nil
}

// Generate the manifest file.
func (m *Manifest) Generate() (helper.Output, error) {
	var captured []capturedRecord

	flags := make(map[string]flagdef.InternalFlag)
	for k, v := range m.dtos {
		flags[k] = dtocore.ConvertDtoToInternalFlag(&v)
	}

	output := helper.Output{}

	definitions, err := manifest.GenerateDefinitionFromInternalFlags(
		flags, manifest.WithLogger(slog.New(slogHandlerForRecords(&captured))))
	for _, rec := range captured {
		output.Add(rec.message, slogLevelToOutputLevel(rec.level))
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
	definitionsJSON, err := json.MarshalIndent(flagManifest, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encoding the flag manifest: %w", err)
	}

	return string(definitionsJSON), nil
}

func (m *Manifest) storeManifest(definitionsJSON string) error {
	err := os.WriteFile(m.flagManifestDestination, []byte(definitionsJSON), 0o600)
	if err != nil {
		return fmt.Errorf("writing the flag manifest: %w", err)
	}

	return nil
}

type capturedRecord struct {
	message string
	level   slog.Level
}

// captureHandler records each slog record for replay into helper.Output. The manifest generator logs flat records,
// without groups or attributes added to its logger: the handler it embeds drops those.
type captureHandler struct {
	slog.Handler

	records *[]capturedRecord
}

func (*captureHandler) Enabled(context.Context, slog.Level) bool { return true }

//nolint:gocritic // hugeParam: signature fixed by log/slog.Handler
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	message := r.Message
	r.Attrs(func(a slog.Attr) bool {
		message += " " + a.Key + "=" + a.Value.String()

		return true
	})

	*h.records = append(*h.records, capturedRecord{level: r.Level, message: message})

	return nil
}

func slogHandlerForRecords(records *[]capturedRecord) slog.Handler {
	return &captureHandler{Handler: slog.DiscardHandler, records: records}
}

// slogLevelToOutputLevel maps an error to the error level; the manifest generator logs nothing but warnings and
// errors.
func slogLevelToOutputLevel(level slog.Level) helper.Level {
	if level >= slog.LevelError {
		return helper.ErrorLevel
	}

	return helper.WarnLevel
}
