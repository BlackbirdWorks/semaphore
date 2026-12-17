package storename

import (
	"strings"
	"unicode"
)

const (
	// MaxMongoDatabase is the longest database name MongoDB accepts, in bytes.
	MaxMongoDatabase = 63
	// MaxMongoNamespace is the longest namespace (database, a dot and collection) MongoDB accepts, in bytes.
	MaxMongoNamespace = 255

	mongoDatabaseForbidden = "/\\. \"$*<>:|?"
	mongoSystemPrefix      = "system."
)

// ValidMongoDatabase reports whether name is a MongoDB database name: not empty, at most [MaxMongoDatabase] bytes, none
// of the characters / \ . space " $ * < > : | ? and no control character.
func ValidMongoDatabase(name string) bool {
	return name != "" && len(name) <= MaxMongoDatabase && !strings.ContainsAny(name, mongoDatabaseForbidden) &&
		!strings.ContainsFunc(name, unicode.IsControl)
}

// ValidMongoCollection reports whether name is a collection of the database that a flag source may read: not empty, no
// $, slash, backslash or control character, not in the system. namespace, and with the database name within
// [MaxMongoNamespace] bytes.
func ValidMongoCollection(database, name string) bool {
	return name != "" && !strings.HasPrefix(name, mongoSystemPrefix) &&
		!strings.ContainsAny(name, "$/\\") && !strings.ContainsFunc(name, unicode.IsControl) &&
		len(database)+1+len(name) <= MaxMongoNamespace
}
