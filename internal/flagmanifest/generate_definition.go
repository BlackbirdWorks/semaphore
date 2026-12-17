package flagmanifest

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/flagmanifest/model"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// GenerateDefinitionFromFlags builds the flag definitions of the manifest from flags. The flags that are ignored are
// logged with the logger of ctx.
func GenerateDefinitionFromFlags(ctx context.Context, flags map[string]flagdef.Flag) (
	map[string]model.FlagDefinition, error) {
	logger := logctx.From(ctx)
	definitions := make(map[string]model.FlagDefinition)

	for flagName, rawFlag := range flags {
		internalFlag, ok := rawFlag.(*flagdef.InternalFlag)
		if !ok || internalFlag == nil {
			logger.LogAttrs(
				ctx,
				slog.LevelError,
				"unexpected flag type, expected InternalFlag",
				slog.String("flag", flagName),
			)

			continue
		}

		if internalFlag.Variations == nil {
			logger.LogAttrs(
				ctx,
				slog.LevelError,
				"flag ignored: no variations provided",
				slog.String("flag", flagName),
			)

			continue
		}

		flagType, err := FlagTypeFromVariations(*internalFlag.Variations)
		if err != nil {
			return definitions, fmt.Errorf("invalid configuration for flag %s: %w", flagName, err)
		}

		metadata := internalFlag.Metadata
		if metadata == nil {
			m := make(map[string]any)
			metadata = &m
		}

		defaultValue, ok := (*metadata)["defaultValue"]
		if !ok {
			logger.LogAttrs(
				ctx,
				slog.LevelWarn,
				"flag ignored: no default value provided",
				slog.String("flag", flagName),
			)

			continue
		}

		description, ok := (*metadata)["description"].(string)
		if !ok {
			description = ""
		}

		definition := model.FlagDefinition{
			FlagType:     flagType,
			DefaultValue: defaultValue,
			Description:  description,
		}
		definitions[flagName] = definition
	}

	return definitions, nil
}

// GenerateDefinitionFromInternalFlags builds the flag definitions of the manifest from internal flags.
func GenerateDefinitionFromInternalFlags(ctx context.Context, flags map[string]flagdef.InternalFlag) (
	map[string]model.FlagDefinition, error) {
	asFlag := make(map[string]flagdef.Flag, len(flags))
	for name := range flags {
		f := flags[name]
		asFlag[name] = &f
	}

	return GenerateDefinitionFromFlags(ctx, asFlag)
}
