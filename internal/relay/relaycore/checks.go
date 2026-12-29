package relaycore

import (
	"context"
	"log/slog"
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// useAttr is the attribute of a check line that says what uses the connection: flagSource, segments or exporter.
const useAttr = "use"

// The values of [useAttr].
const (
	useFlagSource = "flagSource"
	useSegments   = "segments"
	useExporter   = "exporter"
)

// flagSourceUse is the attributes of the check of an object store: it is the check of a flag source.
func flagSourceUse() []slog.Attr { return []slog.Attr{slog.String(useAttr, useFlagSource)} }

// oneCheckForEachUse keeps one check line for each use of a connection. Every connection has an object store, and so a
// flag-source check, but only a connection that a flag source names is used as one: for the others the check is dropped
// when a segment store or an exporter checks the connection, and is a skipped check (a debug line) when nothing does.
// A connection that only an exporter without a start check uses is skipped too, and its line names that use. The
// segments check of a connection that has another use says nothing when no segment uses it.
func oneCheckForEachUse(cfg *bootstrap.Config, targets []connectcheck.Target) []connectcheck.Target {
	source := flagSourceConnections(cfg)
	exported := exporterConnections(cfg)
	other := map[string]struct{}{}
	checkedExporter := map[string]struct{}{}

	for i := range targets {
		if !isFlagSourceCheck(&targets[i]) {
			other[targets[i].Name] = struct{}{}
		}

		if hasUse(&targets[i], useExporter) {
			checkedExporter[targets[i].Name] = struct{}{}
		}
	}

	out := make([]connectcheck.Target, 0, len(targets))

	for i := range targets {
		target := targets[i]
		_, isSource := source[target.Name]
		exporter, isExported := exported[target.Name]

		if hasUse(&target, useSegments) {
			target.UsedElsewhere = isSource || isExported
		}

		if isFlagSourceCheck(&target) && !isSource {
			_, checked := checkedExporter[target.Name]

			switch {
			case checked:
				continue
			case isExported:
				target.Check = nil
				target.Attrs = []slog.Attr{slog.String(useAttr, useExporter), slog.String("exporter", exporter)}
			default:
				if _, elsewhere := other[target.Name]; elsewhere {
					continue
				}

				target.Check = func(context.Context) error { return connectcheck.ErrNotUsed }
			}
		}

		out = append(out, target)
	}

	return out
}

// exporterConnections are the connections that the exporters of the bootstrap file read or write through, each with
// the name of the first exporter that does.
func exporterConnections(cfg *bootstrap.Config) map[string]string {
	names := map[string]string{}

	for _, exporter := range slices.Sorted(maps.Keys(cfg.Exporters)) {
		entry := cfg.Exporters[exporter]

		for _, name := range []string{entry.Connection, entry.ReadConnection} {
			if _, seen := names[name]; !seen && name != "" {
				names[name] = exporter
			}
		}
	}

	return names
}

func isFlagSourceCheck(target *connectcheck.Target) bool { return hasUse(target, useFlagSource) }

func hasUse(target *connectcheck.Target, use string) bool {
	for _, attr := range target.Attrs {
		if attr.Key == useAttr && attr.Value.String() == use {
			return true
		}
	}

	return false
}

// flagSourceConnections are the connections that the bootstrap file names as a place to read flags or segments from.
func flagSourceConnections(cfg *bootstrap.Config) map[string]struct{} {
	names := map[string]struct{}{}

	if cfg.FlagSets != nil {
		for _, source := range cfg.FlagSets.Sources {
			names[source.Connection] = struct{}{}
		}
	}

	if cfg.Flags != nil {
		for _, entry := range cfg.Flags.Sources {
			names[entry.Connection] = struct{}{}
		}

		for _, entry := range cfg.Flags.Segments {
			names[entry.Connection] = struct{}{}
		}
	}

	return names
}
