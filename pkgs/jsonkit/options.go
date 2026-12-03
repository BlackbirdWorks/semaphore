package jsonkit

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"slices"
	"sync"
	"time"
)

// Wire is the option set of every encoding that a client, another replica, a file or a hash can see. It gives the
// bytes that encoding/json (v1) gave, so that a body, an ETag or a state id does not change:
//
//   - Deterministic: map members are sorted by key (v1 sorted them; v2 does not by default), so that the same value
//     always has the same bytes, which ETags and signed webhook bodies rely on.
//   - FormatNilSliceAsNull and FormatNilMapAsNull: a nil slice or map is null, not [] or {} (v2 default).
//   - EscapeForHTML and EscapeForJS: <, > and & are written as <, > and &, and U+2028 and U+2029 as
//     and  , as v1 did.
//   - AllowInvalidUTF8: a string with invalid UTF-8 is written with U+FFFD instead of failing (v1 did; v2 fails).
//   - AllowDuplicateNames: the output of a custom marshaler is not refused for a repeated name (v1 did not check).
//   - PreserveRawStrings: a raw value (jsontext.Value, a stored encoding) keeps its escapes (v1 did).
//   - a [time.Duration] is a number of nanoseconds (v1 did; v2 has no default form for it and fails).
//   - a [Number] is written as the literal that it holds.
func Wire() interface{ jsonv2.Options } {
	return wireSet()
}

// wireSet is [Wire], built once: the marshalers of an option set are looked up by the identity of the set, so a set
// that is built for each call makes v2 build its table of marshalers for each call (about half of an answer).
//
//nolint:gochecknoglobals // a set of options is built once and never changes
var wireSet = sync.OnceValue(func() jsonv2.Options {
	return jsonv2.JoinOptions(
		jsonv2.WithMarshalers(
			jsonv2.JoinMarshalers(jsonv2.MarshalToFunc(writeDuration), jsonv2.MarshalToFunc(writeNumber)),
		),
		jsonv2.Deterministic(true),
		jsonv2.FormatNilSliceAsNull(true),
		jsonv2.FormatNilMapAsNull(true),
		jsontext.EscapeForHTML(true),
		jsontext.EscapeForJS(true),
		jsontext.AllowInvalidUTF8(true),
		jsontext.AllowDuplicateNames(true),
		jsontext.PreserveRawStrings(true),
	)
})

// Lenient is the option set of input that GO Feature Flag accepts through encoding/json (v1), and so must be accepted
// here with the same meaning: SDK requests, flag set and flag files, admin requests, documents of the control plane.
//
//   - MatchCaseInsensitiveNames: "Key" and "KEY" fill the field "key" (v2 matches the exact case only).
//   - AllowDuplicateNames: a repeated member is read, the last value wins (v2 fails).
//   - AllowInvalidUTF8: invalid UTF-8 in a string becomes U+FFFD (v2 fails).
//   - a [time.Duration] is read from a number of nanoseconds (v1 did; v2 has no default form for it and fails).
//   - a [Number] is read as the literal of a JSON number.
//
// A repeated member inside an object that is read into an any or a typed value is merged by v2 where v1 replaced it;
// [LenientReplacing] has the v1 reading for an any. [Lenient] does not, because the reader of an any that it needs is
// slower than the one of v2 and every request body goes through it.
func Lenient() interface{ jsonv2.Options } {
	return lenientSet()
}

// LenientReplacing is [Lenient] with a reader for an any in which a repeated member replaces the earlier one, as it
// did in v1 (v2 merges two objects, and refuses an object followed by an array of the same name). It is slower: use it
// where that reading is the point.
func LenientReplacing() interface{ jsonv2.Options } {
	return replacingSet()
}

// The sets are built once: v2 looks up the table of marshalers and unmarshalers of an option set by the identity of
// the set, so a set that is built for each call makes v2 build the table for each call (about half of the time of a
// request, and half of its allocations).
//
//nolint:gochecknoglobals // a set of options is built once and never changes
var lenientSet = sync.OnceValue(func() jsonv2.Options { return withReaders() })

//nolint:gochecknoglobals // a set of options is built once and never changes
var replacingSet = sync.OnceValue(func() jsonv2.Options { return withReaders(readFloat) })

//nolint:gochecknoglobals // a set of options is built once and never changes
var literalSet = sync.OnceValue(func() jsonv2.Options { return withReaders(readLiteral) })

// withReaders is the option set of [Lenient] with the reader of an any that it is given, if any: the options that
// replace one another (the list of unmarshalers) are in one set, so that no order of the options of a call drops one.
func withReaders(anyReader ...func(*jsontext.Decoder, *any) error) interface{ jsonv2.Options } {
	readers := []*jsonv2.Unmarshalers{jsonv2.UnmarshalFromFunc(readDuration), jsonv2.UnmarshalFromFunc(readNumber)}
	readers = slices.Grow(readers, len(anyReader))

	for _, reader := range anyReader {
		readers = append(readers, jsonv2.UnmarshalFromFunc(reader))
	}

	return jsonv2.JoinOptions(
		jsonv2.WithUnmarshalers(jsonv2.JoinUnmarshalers(readers...)),
		jsonv2.MatchCaseInsensitiveNames(true),
		jsontext.AllowDuplicateNames(true),
		jsontext.AllowInvalidUTF8(true),
	)
}

// Strict is [Lenient] that also rejects a member that no field names (RejectUnknownMembers): the configuration input
// that was strict before (the DisallowUnknownFields of v1).
func Strict() interface{ jsonv2.Options } {
	return jsonv2.JoinOptions(Lenient(), jsonv2.RejectUnknownMembers(true))
}

// Readable is [Wire] without the escaping of <, > and &, for text that people read (a change log, a redaction
// comparison). U+2028 and U+2029 stay escaped, as v1 did when HTML escaping was off.
func Readable() interface{ jsonv2.Options } {
	return jsonv2.JoinOptions(Wire(), jsontext.EscapeForHTML(false))
}

// Indented is [Wire] with the lines indented by indent, for documents that people read or review (the OpenAPI
// document, the schemas, the output of the command line). It has no prefix.
func Indented(indent string) interface{ jsonv2.Options } {
	return jsonv2.JoinOptions(Wire(), jsontext.WithIndent(indent))
}

// writeDuration writes a duration as its number of nanoseconds, the form of encoding/json (v1).
func writeDuration(enc *jsontext.Encoder, value time.Duration) error {
	err := enc.WriteToken(jsontext.Int(int64(value)))
	if err != nil {
		return asIs(err)
	}

	return nil
}

// readDuration reads a duration from its number of nanoseconds, the form of encoding/json (v1).
func readDuration(dec *jsontext.Decoder, value *time.Duration) error {
	var nanos int64

	err := jsonv2.UnmarshalDecode(dec, &nanos)
	if err != nil {
		return asIs(err)
	}

	*value = time.Duration(nanos)

	return nil
}
