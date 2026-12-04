// Package objectstore is the read port of the flag source that polls object stores: the small [ObjectStore]
// interface through which the relay reads flag set files and flag files, and the errors and types of its answers.
//
// A store reads one object (a conditional read by ETag, a size limit, the errors of a missing, refused, throttled or
// oversized object), and a store that can list its keys also implements [Lister], which returns the keys below a
// prefix a page at a time with a marker for each, so that a caller can tell that an object changed without reading
// it. The code that calls the port is the polling flag source (internal/relay/flagsource/polling), which is why the
// port lives under flagsource: the stores are adapters of it.
//
// The port holds no store and imports no SDK. One package per store implements it: s3store (on the S3 client of a
// named connection), filestore (a local directory: a volume mount, a ConfigMap), httpstore (which also serves a GitHub
// repository), gcsstore and azurestore. The HTTP (and GitHub), Google Cloud Storage and Azure Blob stores pass the same
// conformance suite as the others; the HTTP store has no Lister (a server and a repository cannot be listed), so a
// source on it names its flag set files by key.
// What several stores share (key rules, bounded body reads, the rules of the HTTP and cloud settings) is in
// storekit; storetest is the conformance suite every store passes; ratelimit is a decorator that limits the requests
// of a store.
package objectstore
