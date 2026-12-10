package segmentruntime

import (
	"fmt"
	"strconv"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// Store is what the relay knows about one connection of the bootstrap file when it checks a dynamic segment:
// the kind of the connection and what a store of that kind serves.
type Store struct {
	// Capabilities states what the kind serves, as the adapter of the kind builds it: no connection is opened and no
	// method is called. It is the zero value for a kind that cannot serve segments (a bucket, a stream).
	Capabilities segment.StoreCapabilities
	// Kind is the type of the connection, as the bootstrap file names it, for example "redis". It is used in the
	// reasons only.
	Kind string
}

// Stores tells the relay which connections of the bootstrap file exist and what each can serve. The relay only
// uses the interfaces of [segment]: nothing here depends on a kind of store. A nil Stores means that the
// connections are not known and the definitions are not checked against them.
type Stores interface {
	// Store returns the facts of the named connection; false when the bootstrap file has no such connection.
	Store(connection string) (Store, bool)
}

// StoreTable is a [Stores] held in a map by connection name.
type StoreTable map[string]Store

// Store returns the facts of the named connection.
func (t StoreTable) Store(connection string) (Store, bool) {
	facts, ok := t[connection]

	return facts, ok
}

// DynamicCheck is the outcome of checking the dynamic definitions of a document against the connections.
type DynamicCheck struct {
	// Reasons are the path addressed reasons, in document order.
	Reasons []string
	// Names are the names of the definitions that have a reason, in document order.
	Names []string
}

// CheckDynamic checks every dynamic definition of the document against the connections of the bootstrap file: the
// connection exists, its kind can serve segments, and it serves the mode of the definition. The shape of a definition
// (the keys layout with the snapshot mode, the version block) is checked by [flagspec.ValidateSegments] before.
func CheckDynamic(doc *flagspec.SegmentsDocument, stores Stores) DynamicCheck {
	var out DynamicCheck

	for i := range doc.Segments {
		def := &doc.Segments[i]
		if def.Connection == "" {
			continue
		}

		path := "segments[" + strconv.Itoa(i) + "]"
		before := len(out.Reasons)

		if stores == nil {
			continue // the connections are not known: nothing to check them against
		}

		facts, ok := stores.Store(def.Connection)

		switch {
		case !ok:
			out.Reasons = append(out.Reasons, fmt.Sprintf(
				"%s.connection: %q is not a connection of the bootstrap file", path, def.Connection))
		case !facts.Capabilities.Serves():
			out.Reasons = append(out.Reasons, fmt.Sprintf(
				"%s.connection: %q is a %q connection, which cannot serve segments", path, def.Connection, facts.Kind))
		default:
			err := segment.RequireMode(def.Name, segment.Mode(def.Mode), facts.Kind, &facts.Capabilities)
			if err != nil {
				out.Reasons = append(out.Reasons, path+".mode: "+err.Error())
			}

			if facts.Capabilities.RefusesKey && def.Key != "" {
				out.Reasons = append(out.Reasons, fmt.Sprintf(
					"%s.key: a %q connection names the items by the segment name: remove key", path, facts.Kind))
			}
		}

		if len(out.Reasons) > before {
			out.Names = append(out.Names, def.Name)
		}
	}

	return out
}
