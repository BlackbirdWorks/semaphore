package flagdata

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
)

// Names of the virtual connection and of the channel of the objects of a generation.
const (
	// VirtualConnection is the connection name of the objects that exist only in memory (the flag set documents the
	// consumer builds from flag set files). It cannot clash with a connection of the bootstrap file: their names start
	// with a letter.
	VirtualConnection = "$flagsets"
	// Channel is the channel of every generation.
	Channel = "computed"
)

// nameRE is the rule for the name of a flag set and of an object.
var nameRE = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

// objectName is the name of a flag or segments object: stable, valid, and different for different content at one
// location, so that two flag sets that hold two versions of a file never share a name.
func objectName(kind, connection, key, sum string) string {
	hash := sha256.Sum256([]byte(kind + "\x00" + connection + "\x00" + key))

	return "f-" + hex.EncodeToString(hash[:6]) + "-" + sum[:8]
}

// setObjectName is the name of the in-memory document of one flag set file.
func setObjectName(origin string) string {
	hash := sha256.Sum256([]byte(origin))

	return "s-" + hex.EncodeToString(hash[:6])
}

// keyHash is what the consumer remembers of an API key: never the key.
func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))

	return hex.EncodeToString(sum[:16])
}
