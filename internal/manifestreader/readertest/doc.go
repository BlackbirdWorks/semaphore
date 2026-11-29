// Package readertest is the conformance suite of the manifest reader over a store: what a connection type gives
// the relay once its [manifestreader.ObjectStore] is plugged into a [manifestreader.Reader]. A connection type
// passes when [Run] passes on it.
//
// The suite for the store itself is the storetest package: it executes the contract of one Get. This suite goes
// one level up and runs a real reader on the store: it checks that the manifest and the documents of every kind
// (flag files, flag-set documents, segment definitions) arrive as they were published, that a checksum mismatch, a
// missing object, an invalid manifest and an unsupported apiVersion end in the documented state, that the last
// known good content survives each of them, and that a round of a steady state costs one conditional request of the
// manifest, whatever the number of flag sets. A store that passes storetest and then fails here does not fit the
// reader (an ETag that is not sent back, a manifest write that is visible before its objects).
//
// The suite needs the same handle as storetest: a [Fixture] with the store and a [storetest.Backend] through which
// it publishes. It uses Put and Delete only, so a backend that cannot fail or hang a read still runs every case.
// The suite never compares an ETag with a literal: it takes the ETag a store gave and checks that the reader
// sends it back.
//
// A package that runs the suite pins its clock first (clocktest.Freeze in TestMain), as the reader reads it.
package readertest
