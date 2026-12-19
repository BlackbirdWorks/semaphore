// Package flagspec is the document format of the files that the Semaphore relay proxy reads from a store (for
// example S3): the flag files, the segments files and the documents that the relay builds of them (the flag-set
// documents and the Document of a generation, which no program writes for the relay any more).
//
// A program that checks a flag file or a segments file reads it with an Unmarshal function into the exported
// structs and runs the Validate functions on it. The relay does the same. The Validate functions check structure
// only: the targeting queries are compiled by the engine, which the flagcheck package runs, so a flag can pass here
// and still be refused at load.
//
// # Format
//
// The Document (kind "Manifest") and the flag-set documents are YAML (JSON is accepted on read) and start with a
// header: apiVersion "semaphore/v1" and kind "Manifest" or "FlagSet". Flag objects are
// headerless: a flag file is a top-level map keyed by flag names, which is the flag file format that the engine
// loads today (flag format v1). Their version and text format are listed in its entry in the Document.
//
// Output is deterministic: fields keep the order of the structs, map keys are sorted, no anchors or aliases are
// written and every string that a YAML 1.1 or 1.2 reader could read as another type (yes, no, on, off, y, n,
// 007, 1e3, 2026-01-01, null, ...) is double quoted.
//
// # Reading and validating
//
// The Unmarshal functions read YAML and JSON through one reader. A boolean, number or date key of a string-keyed map
// (variations, percentage, metadata, flag names) is read as its text, as GO Feature Flag reads it: `True:` is the name
// "True". Field names are case sensitive; duplicate keys, null keys, keys of a free-form value that are no strings,
// NaN, infinity, a second YAML document and an integer field with a fraction or an overflow are a
// *DecodeError, which never contains the text of a value. A float keeps its type (written 2.0) and an integer
// stays an integer, in both formats. Anchors, aliases and merge keys are accepted on read and never written.
//
// The Validate functions return a *ValidationError whose FieldErrors carry a stable Code, the Kind of the entry
// (object, flag set, flag, document), its Name and Index, so a reader can keep the good entries and drop the bad
// ones without parsing text. Of two objects or flag sets with one name, and of an API key held by two flag sets,
// the first in document order keeps it and the later one has the problem. An object with a newer content version
// is an entry problem (CodeUnsupportedVersion), not a failure of the Document. A wrong kind or apiVersion rejects
// the document whole (*KindError, *UnsupportedVersionError; they match ErrInvalid too).
//
// # Compatibility
//
// Within a version only additive optional fields are allowed. Readers ignore unknown fields of
// documents (the Unmarshal functions report them in DecodeInfo) so an older relay reads the documents of a newer
// writer. A document with an unsupported apiVersion or the wrong kind is rejected whole. A breaking change is
// a new apiVersion with new types side by side.
//
// The Go API of this package follows semantic versioning from its first release. It is the only public,
// stability-guaranteed Go package of the module; the production files import only the standard library and
// gopkg.in/yaml.v3.
package flagspec
