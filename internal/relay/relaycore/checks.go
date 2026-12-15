package relaycore

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// useAttr is the attribute of a check line that says what uses the connection: flagSource, segments or exporter.
const useAttr = "use"

// flagSourceUse is the attributes of the check of an object store: it is the check of a flag source.
func flagSourceUse() []slog.Attr { return []slog.Attr{slog.String(useAttr, "flagSource")} }

// oneCheckForEachUse keeps one check line for each use of a connection. Every connection has an object store, and so a
// flag-source check, but only a connection that a flag source names is used as one: for the others the check is dropped
// when a segment store or an exporter checks the connection, and is a skipped check (a debug line) when nothing does.
func oneCheckForEachUse(cfg *bootstrap.Config, targets []connectcheck.Target) []connectcheck.Target {
	source := flagSourceConnections(cfg)
	other := map[string]struct{}{}

	for i := range targets {
		if !isFlagSourceCheck(&targets[i]) {
			other[targets[i].Name] = struct{}{}
		}
	}

	out := make([]connectcheck.Target, 0, len(targets))

	for i := range targets {
		target := targets[i]

		if isFlagSourceCheck(&target) {
			if _, used := source[target.Name]; !used {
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

func isFlagSourceCheck(target *connectcheck.Target) bool {
	for _, attr := range target.Attrs {
		if attr.Key == useAttr && attr.Value.String() == "flagSource" {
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
