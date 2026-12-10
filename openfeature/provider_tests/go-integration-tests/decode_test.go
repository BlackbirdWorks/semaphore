package integrationtests_test

import "encoding/base64"

// decode returns the value that encoded holds in base64. The module is separate from the root one and cannot import
// internal/testsecret; the same rule applies: no secret-looking literal in the source.
func decode(encoded string) string {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		panic("invalid base64 fixture: " + err.Error())
	}

	return string(raw)
}
