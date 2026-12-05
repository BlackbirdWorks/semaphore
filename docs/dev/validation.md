# Validation of the bootstrap file

The bootstrap file is checked with the rules written on the struct tags of its Go types
(`internal/relay/bootstrap`), run by `pkgs/validate`, a thin layer over
`github.com/go-playground/validator/v10`. Not every struct is converted yet: the list is
`taggedRoots` in `internal/relay/bootstrap/validate_tags_test.go`, and `ruleRoots` in `schema_rules.go`.

## How a field is checked

- The tag key is `rule` (`validate.TagName`), not `validate`. Why: the `struct-tag` check of `revive` knows only the
  tags of the library under `validate` and refuses the rules this repository registers. A tag nobody registered is an
  error of `Validator.Validate`, never a panic.
- A field with a key in the file carries a `rule` tag, or the mark `rule:"-"` ("no rule here"). A struct-typed field
  is walked and needs no tag. `TestValidateTags_EveryFieldHasARule` fails for a field with neither, so a new field
  cannot skip validation silently.
- `Validator.Validate(ctx, prefix, value)` returns `Violation{Path, Tag, Param, Detail}`. The path is the one the
  file uses (`connections.main.sentinel.addresses[1]`: map keys after a dot, indexes in brackets). It is found by
  walking the type, never from a value.
- `Detail` is made from the tag and its parameter, never from the value: a value can be a secret.
- `bootstrap` turns each violation into an `*Error` with the sentinel of the tag (`sentinelOf`), so `errors.Is`
  keeps working, and the line of the key and the "set by" source are added like for any other error.

## Add a rule

1. A tag of the library (`required`, `min=1`, `max=20`, `oneof=a b`, `dive`, `omitempty`). A `min` or `max` on a
   `Duration` is a duration bound (`min=1s`); the type is converted by `rules.Type` in `newRules`.
2. A tag of this repository that says one thing about one field: add it to `builtinRules` in `pkgs/validate/rules.go`
   when any package can use it (`hostport`, `nospace`, `endpoint`, `filled`), or register it in `newRules` in
   `validate_rules.go` when only the bootstrap file needs it (`cloudkeyjson`).
3. A rule over several fields or over a list (two fields that exclude each other, a duplicate in a list, a bound that
   depends on another setting): a struct-level function registered with `validate.Struct` in `newRules`. It reports
   the key (`report("addresses[1]", tag, param)`; a path below the struct is allowed). Add the tag to `customRules`
   with its sentinel and its text (`{param}` stands for the parameter).
4. A `min`, `max` or `oneof` on a number or a string of a converted struct is also put in the JSON schema from the
   tag (`schema_rules.go`): do not write `minimum` or `enum` in a `jsonschema` tag next to it.
   `TestValidateTags_SchemaAgrees` fails when the generated schema lacks a rule.

## What stays hand-written

- Rules that look at other parts of the file: references to connections, names that must be unique across a section,
  listener layout, the flag set sections, the exporters and notifiers (not converted yet).
- `flagspec` keeps its own checks: its tests pin a dependency closure of the standard library and `yaml.v3`.
- The `client:` sections are validated by `pkgs/optyaml` against the option structs of the client libraries, which
  cannot carry tags.

Validation runs when the file is loaded or reloaded, never while a request is served.
