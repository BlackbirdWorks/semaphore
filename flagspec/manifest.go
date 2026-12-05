package flagspec

import "time"

// Document lists the source objects (flag set files, flag files, segment files) that make up the flag data of a
// channel at one generation. The relay computes it itself, from the flag set files it reads on each pass, to
// validate the files together, to tell whether the content changed and to hand the content on (the cache
// directory); no publisher writes it to a store any more.
type Document struct { //nolint:govet // fieldalignment: the field order is the wire order
	// APIVersion is the document version, "semaphore/v1". Empty means the current version when marshalling.
	APIVersion string `json:"apiVersion" yaml:"apiVersion"`
	// Kind is "Manifest". Empty means "Manifest" when marshalling.
	Kind string `json:"kind" yaml:"kind"`
	// Channel names the channel (environment) of the document.
	Channel string `json:"channel" validate:"required" yaml:"channel"`
	// Generation counts the contents the relay has built since it started, starting at 1: it increases by one each time
	// the files on one pass differ from the previous pass. It is a local counter of that relay, not a sequence that
	// replicas share.
	Generation uint64 `json:"generation" validate:"min=1" yaml:"generation"`
	// CreatedAt is informational: when the relay built this content (the last change), when set.
	CreatedAt *time.Time `json:"createdAt,omitempty" yaml:"createdAt,omitempty"`
	// Objects are the source objects of the generation, sorted by name.
	Objects []Object `json:"objects" yaml:"objects"`
}

// Object is one source object of a document: a file that the relay read from a connection, with the
// checksum and size of the bytes it read.
type Object struct { //nolint:govet // fieldalignment: the field order is the wire order
	// Name is the logical name, unique in the document; flag sets reference objects by it.
	Name string `json:"name" validate:"name" yaml:"name"`
	// Kind is KindFlags, KindFlagSets or KindSegments.
	Kind string `json:"kind" yaml:"kind"`
	// Connection names a connection of the relay bootstrap file; it fixes endpoint, bucket and credentials.
	Connection string `json:"connection" validate:"required" yaml:"connection"`
	// Key is the key of the object in the bucket of the connection.
	Key string `json:"key" validate:"required" yaml:"key"`
	// Format is FormatYAML, FormatJSON or (flags only) FormatTOML.
	Format string `json:"format" yaml:"format"`
	// Version is the version of the content schema; 0 means ObjectVersion1.
	Version int `json:"version,omitzero" validate:"gte=0,lte=1" yaml:"version,omitempty"`
	// Checksum is the checksum of the exact stored bytes.
	Checksum Checksum `json:"checksum" yaml:"checksum"`
	// Size is the size of the stored bytes.
	Size int64 `json:"size" validate:"gte=0" yaml:"size"`
	// VersionID is an optional object version id of the store.
	VersionID string `json:"versionId,omitempty" yaml:"versionId,omitempty"`
	// Modified is the modification time that the store reported for the object; zero when it did not say. The relay
	// keeps it so that the date of a flag set is the same on every replica, and survives a restart.
	Modified *time.Time `json:"modified,omitempty" yaml:"modified,omitempty"`
}

// Checksum is a content checksum: an algorithm and a lower-case hex value.
type Checksum struct {
	// Algorithm is AlgorithmSHA256.
	Algorithm string `json:"algorithm" yaml:"algorithm"`
	// Value is the lower-case hex digest.
	Value string `json:"value" yaml:"value"`
}
