// Package manifestreader holds the object stores of the connections of the relay and the types that the cache directory
// keeps.
//
// A store reads one object through the small [ObjectStore] interface (a conditional read by ETag, a size limit, the
// errors of a missing, refused, throttled or oversized object), and a store that can list its keys also implements
// [Lister], which returns the keys below a prefix a page at a time with a marker for each, so that a caller can tell
// that an object changed without reading it. [S3Store] is the implementation on the S3 client of a named connection of
// the connection factory, and [FileStore] the one on a local directory (a volume mount, a ConfigMap). The HTTP, Google
// Cloud Storage and Azure Blob stores are kept and pass the same conformance suite; no connection kind wires them to a
// flag source yet. The storetest package holds the conformance suite of a store; every store passes it.
//
// The package no longer polls anything: the change source of the relay is the package flagsource/polling, which uses
// these stores. What is left of the old reader is the [Snapshot], [Persist] and [Restored] types and the status of the
// cache directory (see the statedir package).
package manifestreader
