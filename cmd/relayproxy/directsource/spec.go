package directsource

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// Names of the virtual connection and objects of a [Source].
const (
	// VirtualConnection is the connection name of the objects that exist only in memory (the flag-set documents the
	// relay builds from flag set files). It cannot clash with a connection of the bootstrap file: their names start
	// with a letter.
	VirtualConnection = "$direct"
	// ManifestKey is the key of the computed manifest in the virtual connection.
	ManifestKey = "manifest.yaml"
	// Channel is the channel of every computed manifest.
	Channel = "direct"

	kindSetFile = "setFile"
)

// Errors of a [Spec] or of a round. Test them with [errors.Is].
var (
	// ErrInvalidSpec is returned for a [Spec] that cannot be used.
	ErrInvalidSpec = errors.New("directsource: invalid specification")
	// ErrNoLister is returned when a source names a connection whose kind cannot list a prefix.
	ErrNoLister = errors.New("directsource: the connection cannot list keys")
	// ErrUnknownConnection is returned for a connection that is not one of the backends.
	ErrUnknownConnection = errors.New("directsource: unknown connection")
	// ErrRound is the cause of every failed round: the previous generation stays.
	ErrRound = errors.New("directsource: round failed")
)

// nameRE is the rule for the name of a flag set and of a manifest object.
var nameRE = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

// FileRef names one object: a connection of the bootstrap file and a key in it.
type FileRef struct {
	Connection string
	Key        string
}

// SourceSpec is a source: the flag set files found under a prefix of a connection.
type SourceSpec struct {
	Connection string
	// Prefix is the key prefix; empty means the whole connection. A prefix that does not end with a slash gets one.
	Prefix string
}

// Spec is what the relay is told to read.
type Spec struct {
	Sources []SourceSpec
}

// objectName is the manifest name of a flag or segments object: stable, valid, and different for different content
// at one location, so that two flag sets that hold two versions of a file never share a name.
func objectName(kind string, ref FileRef, sum string) string {
	hash := sha256.Sum256([]byte(kind + "\x00" + ref.Connection + "\x00" + ref.Key))

	return "f-" + hex.EncodeToString(hash[:6]) + "-" + sum[:8]
}

// setObjectName is the manifest name of the in-memory document of one flag set file.
func setObjectName(origin string) string {
	hash := sha256.Sum256([]byte(origin))

	return "s-" + hex.EncodeToString(hash[:6])
}

// formatOf maps a key to a format by its extension, and reports whether the extension is one the kind reads.
func formatOf(key, kind string) (string, bool) {
	switch strings.ToLower(path.Ext(key)) {
	case ".yaml", ".yml":
		return controlplane.FormatYAML, true
	case ".json":
		return controlplane.FormatJSON, true
	case ".toml":
		return controlplane.FormatTOML, kind == controlplane.KindFlags
	}

	return "", false
}

// normalize returns the spec with its prefixes ready, and refuses what a round could not read.
func (s *Spec) normalize(backends map[string]Backend) (Spec, error) {
	var out Spec

	for _, src := range s.Sources {
		backend, known := backends[src.Connection]

		switch {
		case !known:
			return Spec{}, fmt.Errorf("%w: flagSets.sources: %q", ErrUnknownConnection, src.Connection)
		case backend.Lister == nil:
			return Spec{}, fmt.Errorf("%w: flagSets.sources: connection %q", ErrNoLister, src.Connection)
		}

		prefix := src.Prefix
		if prefix != "" && !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}

		next := SourceSpec{Connection: src.Connection, Prefix: prefix}
		if !slices.Contains(out.Sources, next) {
			out.Sources = append(out.Sources, next)
		}
	}

	return out, nil
}
