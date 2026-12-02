// Package segmentstore tells the relay which kinds of connection of the bootstrap file can serve segments, and in
// which modes. It is the only place of the relay that names the kinds of store: the reconcile engine asks the
// [flagruntime.SegmentStores] it returns and never looks at a kind.
//
// Nothing is opened here. A kind is described by the [segment.StoreCapabilities] that its adapter states
// ([redissegment.Capabilities] for redis, [valkeysegment.Capabilities] for valkey); a store that gains a mode states
// it there, and the compiler checks it.
package segmentstore
