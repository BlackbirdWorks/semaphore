package segments

import (
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// ErrBadMeta is returned by [Writer.Stat] and wrapped by the errors of a change for a metadata record that cannot be
// read.
var ErrBadMeta = store.ErrBadMeta

// ErrUnsupportedFormat is returned when a segment metadata record specifies a format other than 1.
var ErrUnsupportedFormat = store.ErrUnsupportedFormat

// Meta is what the writer records about a segment after every change: the version (a counter that grows by one for
// each change), the time of the change (UTC), the number of members, the layout and the mode. [Writer.Stat] returns it.
type Meta = store.Meta

// Store is the port of a store adapter, see package store.
type Store = store.Store
