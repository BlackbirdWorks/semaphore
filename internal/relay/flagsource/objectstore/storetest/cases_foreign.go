package storetest

import (
	"strings"

	"github.com/stretchr/testify/require"
)

// allCases are the cases of the contract: the core ones, then the ones that probe what a reader may send.
func allCases() []contractCase {
	return append(coreCases(), []contractCase{
		{name: "etag-never-issued-returns-the-object", run: caseForeignETag},
	}...)
}

// longTag is the length of the long foreign tag: 4 KiB, more than any ETag that a store issues.
const longTag = 4096

// caseForeignETag: a reader that sends an ETag which the store never issued (a token of another store, a weak form, a
// quoted one, a very long one) gets the object whole. The tag is not an error of the request and it is not a match:
// "not modified" is for the ETag of the bytes at the key and for no other. The wildcard "*" is left out: in HTTP it
// means "any current representation", so a server may treat it as a match or refuse it (Azurite answers 400, the
// emulator of S3 fails the read), and the relay never sends it.
func caseForeignETag(t TB, fixture Fixture) {
	t.Helper()

	content := []byte(`{"flag":true}`)

	mustPut(t, fixture, keyMain, content)

	issued := mustGet(t, fixture, keyMain, "", bigLimit).ETag

	foreign := []string{
		"never-issued",
		`"never-issued"`,
		`W/"never-issued"`,
		"0",
		`"` + strings.Repeat("a", longTag) + `"`,
	}

	for _, etag := range foreign {
		obj, err := get(t.Context(), t, fixture, keyMain, etag, bigLimit)
		require.NoError(t, err, "[foreign-etag-is-no-error] %q", etag)
		sameBytes(t, content, obj.Bytes, etag)
		require.Equal(
			t,
			issued,
			obj.ETag,
			"the ETag of the object is the one it had, whatever the reader sent: %q",
			etag,
		)
	}
}
