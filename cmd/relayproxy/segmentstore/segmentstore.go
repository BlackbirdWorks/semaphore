package segmentstore

import (
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

// New describes the connections of a bootstrap configuration: every connection by name, with its kind and, for a kind
// that serves segments (one of kinds), the type that serves it. A configuration without connections gives an empty
// table.
func New(cfg *bootstrap.Config, kinds ...Kind) flagruntime.StoreTable {
	byType := kindsByType(kinds)
	table := make(flagruntime.StoreTable, len(cfg.Connections))

	for name := range cfg.Connections {
		conn := cfg.Connections[name]
		kind := conn.Type()
		entry := flagruntime.SegmentStore{Kind: kind}

		if k, ok := byType[kind]; ok {
			entry.Capabilities = k.Capabilities()
		}

		table[name] = entry
	}

	return table
}

// kindsByType indexes kinds by their type; a later kind replaces an earlier one of the same type.
func kindsByType(kinds []Kind) map[string]Kind {
	out := make(map[string]Kind, len(kinds))

	for _, kind := range kinds {
		out[kind.Type()] = kind
	}

	return out
}
