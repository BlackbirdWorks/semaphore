package dynamoproto

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The names of the attributes of an item.
const (
	// AttrPK is the partition key attribute, a string.
	AttrPK = "pk"
	// AttrSK is the sort key attribute, a string.
	AttrSK = "sk"
	// AttrTTL is the time to live of an item in Unix SECONDS, a number: the TTL attribute of the table. It is set on the
	// items of an old generation; it only collects garbage.
	AttrTTL = "ttl"
	// AttrVersion is the version of the segment, a number that only grows: the writer raises it at the end of each change.
	// On a hand-made item a string or a number is read as the version token, see [ExplicitVersion].
	AttrVersion = "version"
	// AttrUpdatedAt is the time of the last change in Unix MILLISECONDS, UTC, a number.
	AttrUpdatedAt = "updatedAt"
	// AttrMembers is the number of members after the last change, a number.
	AttrMembers = "members"
	// AttrMode is the mode the writer was told for the segment, "snapshot" or "lookup", a string.
	AttrMode = "mode"
	// AttrIDs is the String Set of the (normalised) member ids of the set item of the set layout.
	AttrIDs = "ids"
	// AttrLayout is the layout the writer was told for the segment, "keys" or "set", a string.
	AttrLayout = "layout"
	// AttrFingerprint is reserved for the writer: the attribute of the item at [SKFingerprint].
	AttrFingerprint = "fingerprint"
	// AttrGen is the current generation, a number; absent means 0.
	AttrGen = "gen"
	// AttrPending is the mark of a change the writer has begun and not announced, a string (the id of the change).
	AttrPending = "pending"
	// AttrLockOwner is the owner of the writer lock, a string.
	AttrLockOwner = "lockOwner"
	// AttrLockExp is the expiry of the writer lock in Unix MILLISECONDS, a number. A lock is expired when this is before
	// the time of the write that takes it, and that is decided in the condition of that write, never by the TTL.
	AttrLockExp = "lockExp"
)

const (
	// Namespace is the first part of every partition key: the version of this table model. The flags of the same table
	// use "v1#<file>", so the two never meet.
	Namespace = "s1"
	// SKMeta is the sort key of the metadata item.
	SKMeta = "meta"
	// SKFingerprint is the sort key of the item that is reserved for the fingerprint of the writer (partition of the
	// metadata item).
	SKFingerprint = "fp"
	// SKSet is the sort key of the item of the set layout: the one item that holds all the ids of a segment in a
	// generation, as the String Set [AttrIDs].
	SKSet = "set"
	// MaxItemBytes is the limit of DynamoDB for the size of an item, 400 KB. A set segment is one item, so this is the
	// limit of its members: about 400 KB divided by the average id length plus about 3 bytes of overhead each.
	MaxItemBytes = 400 * 1024
	// SKMemberPrefix starts the sort key of a member item.
	SKMemberPrefix = "m#"
	// VersionPrefix starts the version token of an explicit version item, see [ExplicitVersion].
	VersionPrefix = "v:"
	// MetaVersionPrefix starts the version token that is made of the metadata of a segment.
	MetaVersionPrefix = "m:"
	// RetainGenerations is how long the writer keeps the items of an old generation: the [AttrTTL] of an old generation
	// is the time of the switch plus this. It must be longer than the longest interval at which a relay reads the
	// metadata (a relay answers from the old generation until it has read it).
	RetainGenerations = 24 * time.Hour
	// MaxBatchKeys is the most keys one BatchGetItem takes.
	MaxBatchKeys = 100
)

// The limits of DynamoDB on a key, in bytes: a partition key may have 2,048, a sort key 1,024.
const (
	maxPartitionKey = 2048
	maxSortKey      = 1024
	genBase         = 10
	timeBitLen      = 64
)

// MaxIDBytes is the longest member id: it fits the sort key after [SKMemberPrefix].
const MaxIDBytes = maxSortKey - len(SKMemberPrefix)

// The errors of an id, a name and a metadata item.
var (
	// ErrEmptyID is the error for an empty member id: DynamoDB keeps no empty key, so it is no member.
	ErrEmptyID = errors.New("dynamoproto: empty member id")
	// ErrNotUTF8 is the error for an id that is not valid UTF-8: DynamoDB strings are UTF-8.
	ErrNotUTF8 = errors.New("dynamoproto: member id is not valid UTF-8")
	// ErrIDTooLong is the error for an id longer than [MaxIDBytes].
	ErrIDTooLong = errors.New("dynamoproto: member id is too long")
	// ErrBadName is the error for a segment name that makes no partition key.
	ErrBadName = errors.New("dynamoproto: bad segment name")
	// ErrSetTooLarge is the error that the writer returns, before it writes anything, for a set segment whose item
	// would be larger than [MaxItemBytes] (judged by [SetItemBytes]), and when DynamoDB answers that the item size has
	// exceeded the maximum. Nothing is half written. The reader has nothing special for it: a segment that large uses
	// the keys layout.
	ErrSetTooLarge = errors.New("dynamoproto: the set of the segment does not fit in one item")
	// ErrBadMeta is the error for a metadata item that cannot be read: an attribute of the wrong kind or out of range.
	ErrBadMeta = errors.New("dynamoproto: the segment metadata is malformed")
)

// CheckID reports why id cannot be the id of a member item: it is empty, it is not UTF-8, or it is longer than
// [MaxIDBytes]. Such an id is not a member of any segment.
func CheckID(id string) error {
	switch {
	case id == "":
		return ErrEmptyID
	case !utf8.ValidString(id):
		return ErrNotUTF8
	case len(id) > MaxIDBytes:
		return fmt.Errorf("%d bytes, at most %d: %w", len(id), MaxIDBytes, ErrIDTooLong)
	}

	return nil
}

// CheckName reports whether name is a segment name that makes a partition key: 1 to 64 characters of a-z, 0-9, "_"
// and "-" (the names of the segments of the relay).
func CheckName(name string) error {
	if name == "" || len(name) > maxPartitionKey-len(Namespace)-len("##g")-genDigits {
		return ErrBadName
	}

	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return ErrBadName
		}
	}

	return nil
}

// genDigits is the most digits of a generation (an int64).
const genDigits = 19

// MetaPK is the partition key of the metadata item of a segment.
func MetaPK(name string) string { return Namespace + "#" + name }

// MemberPK is the partition key of the members of a segment in a generation.
func MemberPK(name string, gen int64) string {
	return Namespace + "#" + name + "#g" + strconv.FormatInt(gen, genBase)
}

// MemberSK is the sort key of the member item of id, or the error of [CheckID].
func MemberSK(id string) (string, error) {
	err := CheckID(id)
	if err != nil {
		return "", err
	}

	return SKMemberPrefix + id, nil
}

// IDOf is the member id of a sort key of a member item; false for the sort key of another kind of item.
func IDOf(sk string) (string, bool) {
	return strings.CutPrefix(sk, SKMemberPrefix)
}

// GenerationTTL is the [AttrTTL] of an item of a generation that was replaced at now, in Unix seconds.
func GenerationTTL(now time.Time) int64 { return now.Add(RetainGenerations).Unix() }

// SetItemBytes estimates the size of the item of a set segment that holds ids, with the rules of DynamoDB: the length
// of each attribute name and of each value (a string set counts the bytes of its strings). The estimate of a writer
// that compares it with [MaxItemBytes] must leave room for the attributes it adds to the item.
func SetItemBytes(name string, gen int64, ids []string) int {
	size := len(AttrPK) + len(MemberPK(name, gen)) + len(AttrSK) + len(SKSet) + len(AttrIDs)

	for _, id := range ids {
		size += len(id)
	}

	return size
}

// Raw is the attributes of an item as text, by kind: the strings, and the numbers in the form DynamoDB gives them.
type Raw struct {
	// S holds the string attributes.
	S map[string]string
	// N holds the number attributes.
	N map[string]string
}

// Meta is what the writer recorded in the metadata item of a segment.
type Meta struct {
	// UpdatedAt is the time of the last change, UTC; zero when the item has none.
	UpdatedAt time.Time
	// Mode is "snapshot", "lookup" or empty.
	Mode string
	// Pending is the mark of an unannounced change, empty for none.
	Pending string
	// Version grows by one for each change; 0 for an item that has none.
	Version int64
	// Layout is "keys", "set" or empty.
	Layout string
	// Gen is the current generation.
	Gen int64
	// Members is the number of members; it counts only when HasMembers is true.
	Members int64
	// HasMembers says that the item has a count.
	HasMembers bool
}

// HasVersion reports whether the writer announced a change: a hand-made item holds neither version nor time.
func (m Meta) HasVersion() bool { return m.Version != 0 || !m.UpdatedAt.IsZero() }

// Token is the version token of the segment that follows its metadata: the version and the time of the change as one
// opaque string, so an item that is deleted and written again with the same counter is still a change.
func (m Meta) Token() string {
	token := MetaVersionPrefix + strconv.FormatInt(m.Version, genBase)
	if !m.UpdatedAt.IsZero() {
		token += ":" + m.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}

	return token
}

// DecodeMeta reads a metadata item. An attribute of the wrong kind, a number that is not a whole number, or a negative
// version, generation or count is [ErrBadMeta].
func DecodeMeta(raw Raw) (Meta, error) {
	var meta Meta

	for _, field := range []struct {
		dst  *int64
		attr string
	}{{&meta.Version, AttrVersion}, {&meta.Gen, AttrGen}} {
		val, err := whole(raw, field.attr)
		if err != nil {
			return Meta{}, err
		}

		*field.dst = val
	}

	_, counted := raw.N[AttrMembers]
	if counted || raw.S[AttrMembers] != "" {
		val, err := whole(raw, AttrMembers)
		if err != nil {
			return Meta{}, err
		}

		meta.Members, meta.HasMembers = val, true
	}

	updated, err := whole(raw, AttrUpdatedAt)
	if err != nil {
		return Meta{}, err
	}

	if _, has := raw.N[AttrUpdatedAt]; has {
		meta.UpdatedAt = time.UnixMilli(updated).UTC()
	}

	meta.Mode, meta.Layout, meta.Pending = raw.S[AttrMode], raw.S[AttrLayout], raw.S[AttrPending]

	return meta, nil
}

// whole reads a non-negative whole number attribute: 0 when absent.
func whole(raw Raw, attr string) (int64, error) {
	text, ok := raw.N[attr]
	if !ok {
		if _, isString := raw.S[attr]; isString {
			return 0, fmt.Errorf("%w: %s is not a number", ErrBadMeta, attr)
		}

		return 0, nil
	}

	val, err := strconv.ParseInt(text, genBase, timeBitLen)
	if err != nil || val < 0 {
		return 0, fmt.Errorf("%w: %s", ErrBadMeta, attr)
	}

	return val, nil
}

// ExplicitVersion is the version token of an item that a definition names as its version (version.key): the
// attribute [AttrVersion], a string or a number, as text after [VersionPrefix]. False when the item has none.
func ExplicitVersion(raw Raw) (string, bool) {
	if text, ok := raw.S[AttrVersion]; ok {
		return VersionPrefix + text, true
	}

	if text, ok := raw.N[AttrVersion]; ok {
		return VersionPrefix + text, true
	}

	return "", false
}
