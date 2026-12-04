package segmentstore

import (
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
)

// ErrDuplicateKind is returned by [NewKinds] for two kinds of the same type: the list of kinds is written once, by
// the program that wires the relay, so a type twice is a mistake of the program.
var ErrDuplicateKind = errors.New("two kinds of segment store have the same type")

// Kinds are the kinds of store that the relay serves, by their type.
type Kinds map[string]Kind

// NewKinds returns the kinds by type. Two kinds of one type are an error that names the type.
func NewKinds(kinds ...Kind) (Kinds, error) {
	out := make(Kinds, len(kinds))

	for _, kind := range kinds {
		typ := kind.Type()
		if _, found := out[typ]; found {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateKind, typ)
		}

		out[typ] = kind
	}

	return out, nil
}

// New describes the connections of a bootstrap configuration: every connection by name, with its kind and, for a kind
// that serves segments (one of kinds), the type that serves it. A configuration without connections gives an empty
// table.
func New(cfg *bootstrap.Config, kinds Kinds) segmentruntime.StoreTable {
	table := make(segmentruntime.StoreTable, len(cfg.Connections))

	for name := range cfg.Connections {
		conn := cfg.Connections[name]
		kind := conn.Type()
		entry := segmentruntime.Store{Kind: kind}

		if k, ok := kinds[kind]; ok {
			entry.Capabilities = k.Capabilities()
		}

		table[name] = entry
	}

	return table
}
