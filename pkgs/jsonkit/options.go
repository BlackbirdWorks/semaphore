package jsonkit

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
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
}

// Lenient is the option set of input that GO Feature Flag accepts through encoding/json (v1), and so must be accepted
// here with the same meaning: SDK requests, flag set and flag files, admin requests, documents of the control plane.
//
//   - MatchCaseInsensitiveNames: "Key" and "KEY" fill the field "key" (v2 matches the exact case only).
//   - AllowDuplicateNames: a repeated member is read, the last value wins (v2 fails).
//   - AllowInvalidUTF8: invalid UTF-8 in a string becomes U+FFFD (v2 fails).
//   - a [time.Duration] is read from a number of nanoseconds (v1 did; v2 has no default form for it and fails).
//   - a [Number] is read as the literal of a JSON number.
//   - a repeated member of an object read into an any replaces the earlier one (v2 merges two objects, and refuses
//     an object followed by an array of the same name).
func Lenient() interface{ jsonv2.Options } {
	return withAnyReader(readFloat)
}

// withAnyReader is the option set of [Lenient], with the reader of an any that it is given: the options that replace
// one another (the list of unmarshalers) are in one set, so that no order of the options of a call can drop one.
func withAnyReader(anyReader func(*jsontext.Decoder, *any) error) interface{ jsonv2.Options } {
	return jsonv2.JoinOptions(
		jsonv2.WithUnmarshalers(
			jsonv2.JoinUnmarshalers(
				jsonv2.UnmarshalFromFunc(readDuration),
				jsonv2.UnmarshalFromFunc(readNumber),
				jsonv2.UnmarshalFromFunc(anyReader),
			),
		),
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
