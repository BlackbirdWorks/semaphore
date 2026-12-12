package segments

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// Mode is how the relay reads a segment, and so what a change must do.
type Mode = store.Mode

const (
	// ModeSnapshot is a segment that the relay pulls whole into memory. A change is announced.
	ModeSnapshot = store.ModeSnapshot
	// ModeLookup is a segment that the relay asks the store for. A change is not announced: the cache of the relay
	// expires.
	ModeLookup = store.ModeLookup
)

// Layout is how the members of a segment are stored.
type Layout = store.Layout

const (
	// LayoutSet stores the members in one set.
	LayoutSet = store.LayoutSet
	// LayoutKeys stores one key per member (lookup only).
	LayoutKeys = store.LayoutKeys
)

var (
	// ErrBadDefinition is returned for a definition that cannot be written to.
	ErrBadDefinition = errors.New("segments: invalid segment definition")
	// ErrUnknownSegment is returned for a name that no definition has.
	ErrUnknownSegment = errors.New("segments: unknown segment")
)

// Definition says how a segment is stored. It is the part of a segment definition of the relay that a writer needs.
type Definition struct {
	// Name is the name of the segment, 1 to 64 characters of a-z, 0-9, _ and -.
	Name string
	// Key is the key of the set (layout set) or the prefix of the member keys (layout keys). Empty means the default
	// key that the relay uses ([redisproto.DefaultKey] with the prefix of [WithKeyPrefix]).
	Key string
	// VersionKey is the version key that the relays poll. Empty means none: the metadata is the only signal (see the
	// user guide). A change of a snapshot segment writes it; a change of a lookup segment never does (its members change
	// in place and cached answers expire), only [Writer.Bump] writes it for a lookup segment.
	VersionKey string
	// Mode is ModeSnapshot (the default) or ModeLookup.
	Mode Mode
	// Layout is LayoutSet (the default) or LayoutKeys, which needs ModeLookup.
	Layout Layout
}

// withDefaults is the definition with the defaults of the writer applied: the one place that says what an empty mode
// and an empty layout mean (a snapshot set).
func (def Definition) withDefaults() Definition {
	if def.Mode == "" {
		def.Mode = ModeSnapshot
	}

	if def.Layout == "" {
		def.Layout = LayoutSet
	}

	return def
}

func (def *Definition) check() error {
	if !validName(def.Name) {
		return fmt.Errorf("%w: %q is not 1 to %d characters of a-z, 0-9, _ and -", ErrBadDefinition, def.Name,
			flagspec.MaxSegmentNameLen)
	}

	switch def.Mode {
	case ModeSnapshot, ModeLookup:
	default:
		return fmt.Errorf("%w: %s: mode must be snapshot or lookup", ErrBadDefinition, def.Name)
	}

	switch def.Layout {
	case LayoutSet:
	case LayoutKeys:
		if def.Mode != ModeLookup {
			return fmt.Errorf("%w: %s: the keys layout is for the lookup mode", ErrBadDefinition, def.Name)
		}
	default:
		return fmt.Errorf("%w: %s: layout must be set or keys", ErrBadDefinition, def.Name)
	}

	return nil
}

func validName(name string) bool {
	if name == "" || len(name) > flagspec.MaxSegmentNameLen {
		return false
	}

	for _, char := range name {
		switch {
		case char >= 'a' && char <= 'z', char >= '0' && char <= '9', char == '_', char == '-':
		default:
			return false
		}
	}

	return true
}

// DefinitionsOf reads the dynamic segments of a segments document of the relay that live on a connection (a segment
// with a connection; the static ones have no store and are skipped). A document may define segments on several
// connections, each with its own store, so the connection of the store that the writer will use is given and only its
// segments are kept. An empty connection is accepted for a document whose dynamic segments are all on one
// connection; when they are on several, the error names them. The document is validated first.
func DefinitionsOf(doc *flagspec.SegmentsDocument, connection string) ([]Definition, error) {
	err := flagspec.ValidateSegments(doc)
	if err != nil {
		return nil, fmt.Errorf("segments document: %w", err)
	}

	names := map[string]struct{}{}

	for i := range doc.Segments {
		if conn := doc.Segments[i].Connection; conn != "" {
			names[conn] = struct{}{}
		}
	}

	if connection == "" && len(names) > 1 {
		return nil, fmt.Errorf("%w: the segments document has segments on the connections %s: name the connection of "+
			"the store", ErrBadDefinition, strings.Join(slices.Sorted(maps.Keys(names)), ", "))
	}

	var out []Definition

	for i := range doc.Segments {
		seg := &doc.Segments[i]
		if seg.Connection == "" || connection != "" && seg.Connection != connection {
			continue
		}

		def := Definition{Name: seg.Name, Key: seg.Key, Mode: Mode(seg.Mode), Layout: Layout(seg.Layout)}
		if seg.Version != nil {
			def.VersionKey = seg.Version.Key
		}

		out = append(out, def)
	}

	return out, nil
}

// ErrBadReply is returned when a store answers with something that is not what was asked.
var ErrBadReply = store.ErrBadReply
