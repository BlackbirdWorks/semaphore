// Package jsoncompat holds the tests that pin what the JSON decoders of the repository accept and answer. It has no
// code: the inputs are the ones that GO Feature Flag (encoding/json v1) accepts, and the expected results were written
// by the code that used v1, so a decoder that becomes stricter fails here.
package jsoncompat
