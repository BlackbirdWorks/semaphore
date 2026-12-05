// Package spanattr is the operator's choice of what an evaluation span carries besides its own attributes: request
// headers (span attribute http.request.header.<lowercase name>, a list of strings, as the OpenTelemetry semantic
// conventions say) and keys of the flag metadata (flagEvaluation.metadata.<key>, scalar values only).
//
// The lists are checked when they are loaded ([AttributeLists.Check]) and resolved once into a [Set] ([Resolve]): the request
// path then holds names that are ready to look up and no work is left to do per request but the lookups themselves. A
// nil Set is "nothing configured": recording it is one branch.
//
// Headers that carry credentials are refused by name, and every value is cut at [MaxValueBytes], so that a request
// cannot put a secret or a huge value on a span.
package spanattr
