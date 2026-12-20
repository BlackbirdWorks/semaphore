# Document format and engine statistics: internals

For people who work on the `flagspec` package, write another implementation of the document format, or watch the engine caches.

## Wire rules

- Output is deterministic (struct field order, sorted map keys), so the same input gives the same bytes and checksums are
  reproducible.
- YAML and JSON describe the same document. Duplicate keys, keys that are not text (a boolean, number or date key of a string-keyed map such as `variations` is its source text, as GO Feature Flag reads it), NaN and infinity, a second YAML document
  and data after a JSON value are errors. A Marshal function returns `ErrUnsupportedValue` instead of dropping data.
- Numbers keep their type: a float is written with a fraction (`2.0`), an integer stays exact.
- Strings that a YAML reader could read as another type (`yes`, `on`, `null`, `007`, `2026-01-01`) are double quoted.


## Package test and versions

- The `Document` (kind `Manifest`) and flag-set documents start with `apiVersion: semaphore/v1` and a `kind`. Flag objects have no header; their
  version and format are in their entry in the `Document`.
- A document of another `kind` or an unsupported `apiVersion` is rejected whole. Handing a flag-set document to
  `Unmarshal` fails on the first decode.
- Within a version only additive optional fields are allowed. Removing, renaming or re-typing a field, or changing the
  meaning of a value, is a breaking change and gets a new version (`semaphore/v2`) with new types side by side.
- Readers ignore unknown fields: `Unmarshal...` returns them in `DecodeInfo.UnknownFields` (for example
  `objects[2].tier`) and decoding succeeds. An older relay therefore reads the documents of a newer publisher.
- Upgrade relays before publishers write new fields that change behaviour. Additive fields are safe in any order.
- A test pins every exported field and its `json` and `yaml` tags, so a change of the wire format fails the build.

## The `Document` in the cache directory

No program publishes a `Document` for the relay any more. The relay builds one for each generation, and the cache
directory (`cacheDir`, optional) keeps it in `snapshot.json` with the objects it names in `objects/`. The layout, the
version file and what happens with a directory of another version are in `internal/statedir/doc.go`.

## Conformance vectors

`flagspec/testdata/v1/` holds documents any implementation can run against, see its `README.md`.

## Vectors

`flagspec/testdata/v1/forward-compatible/` holds forward-compatible documents: extra fields that this version
does not know (each with a `<file>.unknown` sidecar listing expected unknown paths) or an object entry with a newer
content `version` (with a `<file>.degraded` sidecar listing `<kind> <name> <code> <path>`):

- `manifest-extra-fields.yaml` and `manifest-extra-fields.json`
- `manifest-object-unsupported-version.yaml`
- `flagset-extra-fields.yaml`
- `flags-extra-fields.yaml`
- `segments-extra-fields.yaml`

`flagspec/testdata/v1/invalid/` holds the documents that every reader must reject, with the expected error class in a
sidecar `<file>.error`. Any other implementation of the format can run both sets, see the
[package page](../userguide/go-module/flagspec.md).

A test pins every exported field of the structs with its `json` and `yaml` tags, so a change of the wire format fails
the build.

## Watch the query caches (Go module)

The client keeps the parsed and compiled targeting queries in memory. `Stats` tells you how many, so you can export them as metrics and see a cache that grows or a query that is compiled again and again.

```go
stats := client.EvaluationService().Stats()

fmt.Println(stats.QueriesCompiled, stats.CompiledQueries)
```

- `QueriesCompiled`, `QueriesParsed`: totals since the client started. They stay flat once your flags are loaded and evaluated.
- `ValidatedQueries`, `ParsedQueries`, `ScheduledFlags`: what is held now for the flags you loaded. A reload releases what the removed flags used.
- `CompiledQueries`: query texts of flags that were evaluated without being loaded. Only `Close` empties it; for flags the client loaded it is zero.
- The numbers are read one after the other: a view taken during a reload may not add up.

