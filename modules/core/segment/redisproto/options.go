package redisproto

import "time"

// Layout is how the members of a segment are stored.
type Layout string

const (
	// LayoutSet stores the members in one set. A lookup is SMISMEMBER (Redis 6.2, Valkey 7.2 and later). The
	// lookups of a segment in a call are one SMISMEMBER.
	LayoutSet Layout = "set"
	// LayoutKeys stores one key per member, named <prefix><id>. A lookup is EXISTS.
	LayoutKeys Layout = "keys"
)

// DefaultKey is the key of a segment whose definition names none: <prefix>{<name>} for a set (the name is a hash tag,
// so a temporary key with the same tag lands in the same cluster slot and RENAME works) and <prefix><name>: for the
// keys layout. An empty prefix means [DefaultKeyPrefix]. The providers and the tools that write members use it.
func DefaultKey(prefix, name string, layout Layout) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}

	if layout == LayoutKeys {
		return prefix + name + ":"
	}

	return prefix + "{" + name + "}"
}

// MissingKey is what a lookup of a set segment becomes when the key of the set does not exist.
type MissingKey string

const (
	// MissingUnknown answers Unknown: the segment is not loaded, and the engine applies the failure policy to it. It
	// is an opt-in, fail-closed. An empty set does not exist in Valkey, so an emptied segment is also Unknown.
	MissingUnknown MissingKey = "unknown"
	// MissingNotMember answers NotMember: a missing key is an empty segment. It is the default and saves the EXISTS
	// command.
	MissingNotMember MissingKey = "notMember"
)

const (
	// DefaultTimeout is the per-call timeout when Options.Timeout is zero.
	DefaultTimeout = 100 * time.Millisecond
	// DefaultKeyPrefix is the prefix of the keys of the segments when Options.KeyPrefix is empty.
	DefaultKeyPrefix = "semaphore:segment:"
	// DefaultMaxIDBytes is the longest id that is looked up when Options.MaxIDBytes is zero.
	DefaultMaxIDBytes = 512
	// MaxIDsPerCommand is the most ids that one SMISMEMBER (or script) carries: a segment with more ids in a call is
	// several commands in the same pipeline.
	MaxIDsPerCommand = 1000
)

// SegmentOptions says where the members of one segment are.
type SegmentOptions struct {
	// Layout is LayoutSet (default) or LayoutKeys.
	Layout Layout
	// Key is the key of the set (LayoutSet) or the prefix of the member keys (LayoutKeys). Empty means
	// <KeyPrefix>{<name>} for a set (the name is a hash tag, so a temporary key named with the same tag lands in
	// the same cluster slot and RENAME works) and <KeyPrefix><name>: for keys.
	Key string
	// VersionKey (optional) is the key that holds the version of the segment: a string that the writer of the members
	// changes whenever it changes them. The provider's Version reads it with GET; a missing key is the fixed version
	// [segment.AbsentVersion], not an error. Without it Version fails with the provider's ErrNoVersionKey.
	VersionKey string
	// MissingKey is what a lookup of this set segment becomes when the key of its set does not exist. Empty means the
	// MissingKey of the options of the provider, which is MissingNotMember when empty too. It is a property of the
	// segment: segments that differ in it are served by one provider and looked up in one call.
	MissingKey MissingKey
	// Snapshot makes Init probe the commands of the snapshot mode on this segment: SSCAN of the set, and GET of the
	// version key when there is one. A user that may only run the lookup commands then fails at the start, with an
	// error that names the command, not at the first pull.
	Snapshot bool
	// MetaVersion makes Version follow the metadata that the segment writer records (the hash at [MetaKey]): its
	// version field is the version of the segment while the hash exists. It is set for a snapshot segment whose
	// definition declares no version (VersionKey is empty then). The provider reads all such metadata in one round
	// trip, see its RefreshMeta.
	MetaVersion bool
}

// MetaVersionPrefix starts the version token that is made of the version of the metadata of a segment.
const MetaVersionPrefix = "m:"

// The bounds of the socket timeouts of the clients of the Redis-protocol providers. The bootstrap file checks its
// settings against them, so they are here and not in a provider.
const (
	// MinSocketTimeout is the least positive read, write or dial timeout of a go-redis client that is accepted.
	// go-redis runs the handshake that opens a connection (HELLO and the init pipeline) under the read and write
	// timeouts, and the dial, TLS handshake included, under the dial timeout, and has no separate handshake
	// timeout: the bound is one second so that a value that is accepted does not fail the connection on a link with
	// ordinary latency (TLS, another region, a loaded host).
	MinSocketTimeout = time.Second
	// MinConnWriteTimeout is the least ConnWriteTimeout of a valkey-go client that is accepted. valkey-go applies the
	// timeout to every command of a connection, the commands of its handshake (HELLO, CLIENT SETINFO) included, and
	// has no separate handshake timeout: the bound is one second so that a value that is accepted does not fail the
	// handshake on a link with ordinary latency (TLS, another region, a loaded host).
	MinConnWriteTimeout = time.Second
	// MaxConnWriteTimeout is the most ConnWriteTimeout that is accepted.
	MaxConnWriteTimeout = time.Minute
)
