// Package testsecret decodes fake credentials that tests keep base64-encoded in
// their source, so that no secret-looking literal appears anywhere in the
// repository (secret scanners match literals, not values built at run time).
package testsecret

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/require"
)

// Decode returns the value that encoded holds in standard base64. It panics
// when encoded is not valid base64: a bad fixture is a programming error, and
// the panic keeps call sites usable in package-level test tables.
func Decode(encoded string) string {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		panic("testsecret: invalid base64 fixture: " + err.Error())
	}

	return string(raw)
}

// Value is [Decode] for tests that hold a [testing.TB]: a bad fixture fails the
// test instead of panicking.
func Value(tb testing.TB, encoded string) string {
	tb.Helper()

	raw, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(tb, err, "testsecret: invalid base64 fixture")

	return string(raw)
}
