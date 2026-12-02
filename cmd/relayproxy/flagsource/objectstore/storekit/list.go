package storekit

import (
	"errors"
	"math"
	"strings"
	"unicode"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

// ErrListLoop is the cause of a listing whose continuation token repeats.
var ErrListLoop = errors.New("objectstore: the listing repeats a continuation token")

// CheckNextToken checks the token that a page gives for the next one. A listing that has no token for more pages, or
// repeats the token of its request, never ends: it is a failure of the store, not a long listing.
func CheckNextToken(requested, next string) error {
	if next != "" && next != requested {
		return nil
	}

	return &objectstore.FetchError{Err: ErrListLoop, Reason: objectstore.ReasonError, Retryable: true}
}

// ValidListPrefix reports whether the prefix of a listing, relative to the connection, can name objects of a cloud
// store: it is no absolute path, has no control character or backslash, and with the prefix of the connection fits the
// limit of the services. It may end in a slash, or in part of a name.
func ValidListPrefix(connPrefix, prefix string) bool {
	return !strings.HasPrefix(prefix, "/") && !strings.ContainsFunc(prefix, unicode.IsControl) &&
		!strings.Contains(prefix, "\\") && len(CloudListPrefix(connPrefix, prefix)) <= MaxCloudKeyBytes
}

// CloudListPrefix is the name prefix of a listing of prefix below the prefix of the connection. With no prefix of the
// connection it is prefix itself; with one, the slash after it is part of the prefix, so a sibling that only starts
// with the same letters is never listed.
func CloudListPrefix(connPrefix, prefix string) string {
	if connPrefix == "" {
		return prefix
	}

	return strings.TrimSuffix(connPrefix, "/") + "/" + prefix
}

// RelativeName is the key of an object below the prefix of the connection, the one a Get takes, and false for an object
// that a Get could not read: a name outside the prefix, or one that is no valid key (a placeholder of a folder, a name
// with a control character).
func RelativeName(connPrefix, name string) (string, bool) {
	key := name

	if connPrefix != "" {
		rest, found := strings.CutPrefix(name, strings.TrimSuffix(connPrefix, "/")+"/")
		if !found {
			return "", false
		}

		key = rest
	}

	return key, ValidCloudName(connPrefix, key)
}

// PageSize32 is the number of entries of a page as the 32 bit field of a service request takes it, from the limit of
// the request (see [objectstore.PageSize]).
func PageSize32(limit int) int32 {
	size := objectstore.PageSize(limit)
	if size > math.MaxInt32 || size < 0 {
		return objectstore.MaxPage
	}

	return int32(size)
}
