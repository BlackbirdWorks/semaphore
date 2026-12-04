package storekit

import (
	"errors"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/internal/bodyread"
)

// ValidKey reports whether key is a clean relative slash path.
func ValidKey(key string) bool {
	return fs.ValidPath(key) && key != "." && !strings.ContainsAny(key, "\\\x00")
}

// ValidRepositorySlug reports whether slug is owner/repo: two non-empty parts, none of them "." or "..". It is the one
// rule of the bootstrap validation and of the GitHub store, so that a refusal does not depend on where it is made.
func ValidRepositorySlug(slug string) bool {
	owner, repo, ok := strings.Cut(slug, "/")

	return ok && validSlugPart(owner) && validSlugPart(repo)
}

// ValidProjectSlug reports whether slug is the path of a GitLab project: group/project or group/subgroup/project, two
// or more non-empty parts, none of them "." or "..". A single all-digit segment is a numeric project ID, which GitLab
// documents for the same place.
func ValidProjectSlug(slug string) bool {
	if isNumericID(slug) {
		return true
	}

	parts := strings.Split(slug, "/")

	return len(parts) >= 2 && !slices.ContainsFunc(parts, func(part string) bool { return !validSlugPart(part) })
}

func isNumericID(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

func validSlugPart(part string) bool {
	return part != "" && part != "." && part != ".." && !strings.Contains(part, "/")
}

// Interrupted is the result of a Get whose context ended: the same shape as an S3 request that was cancelled.
func Interrupted(err error) error {
	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
}

// ReadBody reads the body within limit (see [bodyread.Read]). A transfer error, and a body that ends before its
// Content-Length, are retryable.
func ReadBody(body io.Reader, contentLength *int64, limit int64) ([]byte, error) {
	data, err := bodyread.Read(body, contentLength, limit)

	switch {
	case err == nil:
		return data, nil
	case errors.Is(err, bodyread.ErrTooLarge):
		return nil, objectstore.ErrTooLarge
	default:
		return nil, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
	}
}

// WholeSecond is the time as every request of S3 can give it: HeadObject and GetObject carry it in the Last-Modified
// header, which has no fraction, and an endpoint that lists milliseconds (MinIO) would otherwise give another time for
// the same object by listing than by HEAD. The date of a flag set must be the same on every replica, whichever request
// each used.
func WholeSecond(when time.Time) time.Time { return when.Truncate(time.Second) }
