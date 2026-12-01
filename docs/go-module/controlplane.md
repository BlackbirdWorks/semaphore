# Flag files and segments files (`controlplane`)

> **Note.** This page is for Go programs that read or write flag files and segments files with the `controlplane`
> package. The relay proxy reads [flag set files](../relay-proxy/flag-sources.md) and the files they name, and computes
> what it serves itself: no program writes a manifest or an index for it.

The package `github.com/blackbirdworks/semaphore/controlplane` is the format of the files that the relay reads from a
bucket.

- Import one package, fill exported structs, call a `Marshal` function, write the bytes where a flag set file names them.
- The relay decodes and validates with the same package, so "valid for the writer" is "accepted by the relay code".

## Documents

| Document | Header | Content |
| --- | --- | --- |
| Flag file | none | flag name to flag (the [flag format](../configure-flags/create-flags.md)) |
| Segments file | `apiVersion: semaphore/v1`, `kind: Segments` | named segment definitions: static (inline members) and dynamic (in a store) |
| Flag set file | none | the flag set name, API keys and the files it names: see [Flag sets from your buckets](../relay-proxy/flag-sources.md#the-flag-set-file) |

## Flag file

A flag file is the format the engine loads today, without a header (a header key could collide with a flag
name). `Flags` is a `map[string]Flag`; a flag has `variations`, `targeting` rules, `defaultRule`, `scheduledRollout`,
`experimentation`, `metadata`, `trackEvents`, `disable`, `version`, `converter` and `bucketingKey`.

<!-- controlplane-doc: flags -->
```yaml
new-checkout:
  variations:
    "off": false
    "on": true
  targeting:
    - name: beta
      query: beta eq true
      percentage:
        "off": 0.0
        "on": 100.0
  defaultRule:
    variation: "off"
```

The structs mirror the engine's types exactly, so what the engine tells apart stays apart:

- Text fields the engine reads as optional (`name`, `query`, `variation`, `version`, `bucketingKey`, `converter`) are
  `*string`: absent is nil, an explicit empty string is a pointer to `""`.
- Maps and lists are written when they are not nil: `percentage: {}` or `variations: {}` is set but empty, and is
  kept. Nil is left out.
- A nested `scheduledRollout` inside a scheduled step is not part of the format.

## Segments file

A segments file is named by a flag set file in its `segments` entries.

- A segment has no `type`.
- With a `connection` it is a dynamic segment: its members are in a store, and the store kind is the one of the connection in the relay bootstrap file, which a writer of the file cannot see (only the shape of the name is checked).
- Without one it is a static segment with its `members` inline.
- Give exactly one of the two.

<!-- controlplane-doc: segments -->
```yaml
apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta-testers
    members:
      - alice
      - bob
  - name: nobody-yet
    members: []
    onError: notMember
  - name: churned
    connection: audiences
    key: semaphore:segment:{churned}
    version:
      key: semaphore:segment:churned:version
      interval: "5s"
  - name: staff
    connection: audiences
    mode: lookup
    key: 'staff:'
    layout: keys
    missingKey: unknown
    version:
      value: "2026-11-27"
    cache:
      maxEntries: 50000
      ttl: "30s"
```

- `name`: 1 to 64 characters of `a-z`, `0-9`, `_` and `-` (the name that `segment("name")` uses), unique in the document.
- Static segment: `members` (at most 100000 members, 4 MiB in all, each 1 to 4096 bytes, no duplicate). An empty list
  is a static segment with no member.
- Dynamic segment:
  - `mode` is `snapshot` (default, not written) or `lookup`.
  - `key` and `layout` (`set`, default, or `keys`) say where the members are. The `keys` layout is lookup only, so `layout: keys` with `snapshot` is rejected.
  - `missingKey` is `notMember` (default) or `unknown`.
  - `version` is `value` or `key` (not both) with an optional `interval` (`100ms` to `24h`, needs `key`).
  - `cache` (`maxEntries`, `ttl`) is for the `lookup` mode only.
- `onError`: `unknown` (default), `notMember` or `member`.
- The relay tracks segments objects.
  - It decodes and validates each one, keeps its last good content when a later version is invalid, shows it in `/info`, and resolves the `segmentSources` of the flag sets that list it.
  - A segment source that is unresolved (removed, or never good) degrades the flag sets that list it: they keep their last good flags, or are not served when they never had any.
  - The definitions of a good segments object are used for evaluation: the relay hands them to the engine as the segment catalog of the flag sets that list it.
- The `flagcheck` package runs the engine checks on the documents. These are errors:
  - a segment definition that the engine rejects
  - a `segment("name")` of a rule of a flag that the flag set serves that no segment source of the flag set defines (the later source wins on a duplicate flag key, as in the relay)
  - a name that two segment sources of one flag set define

## Writing a flag file

The code below is the `Example` test of the package (`controlplane/example_test.go`), so it compiles and runs with the
tests, and a test keeps this block equal to its source. It validates the flags as the relay does, marshals them and reads
them back.

<!-- controlplane-doc: example -->
```go
// A flag file written by a Go program: validate the flags as the relay does, marshal them, and read them back.
func Example() {
	flags := controlplane.Flags{"new-cart": {
		Variations:  map[string]any{"enabled": true, "disabled": false},
		DefaultRule: &controlplane.Rule{Variation: new("disabled")},
		Targeting: []controlplane.Rule{
			{Name: new("pilot"), Query: new(`plan eq "pilot"`), Variation: new("enabled")},
		},
	}}

	err := controlplane.ValidateFlags(flags)
	if err != nil {
		fmt.Println(err)

		return
	}

	body, err := controlplane.MarshalFlags(flags)
	if err != nil {
		fmt.Println(err)

		return
	}

	// Write body to the flag file that a flag set file names, for example flags/cart.yaml.
	back, _, err := controlplane.UnmarshalFlags(body, controlplane.FormatYAML)
	if err != nil {
		fmt.Println(err)

		return
	}

	fmt.Println(len(back), "flag:", back["new-cart"].Variations["enabled"])
	// Output:
	// 1 flag: true
}
```

## API

| Function | Purpose |
| --- | --- |
| `MarshalFlags`, `MarshalSegments` | deterministic YAML (the default written format) |
| `MarshalFlagsJSON`, `MarshalSegmentsJSON` | the same documents as indented JSON |
| `UnmarshalFlags(data, format)`, `UnmarshalSegments(data)` | read YAML or JSON; return `DecodeInfo` |
| `ValidateFlags(f)`, `ValidateSegments(d)` | the checks the relay runs |

- `UnmarshalFlags` reads `yaml` (or an empty format) and `json`; `toml` returns `ErrUnsupportedFormat`.
- A flag file of the relay may also be TOML: the relay reads it, this package does not write it.

### Errors

- `*DecodeError` (matches `ErrDecode`): a document that is not readable. It has a path, a reason and a line, and never
  the text of a value (a value can be an API key).
- `*KindError` (matches `ErrWrongKind`) and `*UnsupportedVersionError` (matches `ErrUnsupportedAPIVersion`): the
  document is rejected whole. Both also match `ErrInvalid`, as does every validation failure.
- `*ValidationError` (matches `ErrInvalid`): a list of `FieldError`. Each has a stable `Code`, the `Kind` of the entry
  (`object`, `flagSet`, `flag`, `document`), its `Name` and `Index` (`NoIndex` when it has none), a `Path` and a
  `Reason`.
- `ErrChecksumMismatch`, `ErrInvalidChecksum`, `ErrUnsupportedChecksum`, `ErrInvalidExtension`,
  `ErrUnsupportedValue` (a Marshal function met NaN, infinity, a map with non-string keys, invalid UTF-8 or a type
  outside the format).


- An invalid flag refuses its whole flag file in the relay: the flag sets that name it keep their last good version.
- `ValidateFlags` uses the structural rules of the engine, so an accepted flag is not dropped when the relay loads it:
  variations present, none null, all of one type; a default rule; enabled targeting rules with a query and an outcome;
  declared variations; finite, non-negative percentages with a non-zero sum; valid progressive and scheduled rollouts.
  An integer above the int64 range is refused: write it as a float or a string. Queries are compiled by the engine, not
  here.

## Compatibility

Within `semaphore/v1` only additive optional fields are added, readers ignore unknown fields, and a document of another
`kind` or an unsupported `apiVersion` is rejected whole.
