// Package ofrepctx reads the body of an OFREP evaluation request, {"context":{...}}, without the standard decoder
// for the bodies that SDKs send: plain ASCII keys and strings, plain numbers, and objects and lists of them.
//
// [Parse] answers only for bodies where it is certain to give what the standard decoder gives (the lenient options of
// the relay: case-insensitive names, duplicate names allowed, invalid UTF-8 allowed), except that a whole number is
// an int where the conversion of the relay (evalcore.ConvertEvaluationCtxFromRequest) would make it one. For any other
// body (an escape, a non-ASCII byte, an exponent, a long number, a duplicate key, another top-level field, a syntax
// error) it answers false and the caller decodes with the standard decoder, which also gives the error text.
package ofrepctx
