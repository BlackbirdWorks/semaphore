package dynamoproto

import (
	"errors"
	"fmt"
	"slices"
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
	// AttrIDs is the String Set of the (normalised) member ids of the item of the set layout.
	AttrIDs = "ids"
	// AttrSeg is the attribute of a member item of the keys layout that holds the partition key of the segment
	// ("s1#<segment>", [MetaPK]): the partition of the sparse index [IndexMembers]. Only the writer reads it.
	AttrSeg = "seg"
	// AttrMID is the attribute of a member item of the keys layout that holds the member id: the sort key of the sparse
	// index [IndexMembers]. Only the writer reads it.
	AttrMID = "mid"
	// AttrFingerprint is reserved for the writer: the attribute of the item at [SKFingerprint].
	AttrFingerprint = "fingerprint"
	// AttrVersion is the version of the segment, a number that only grows: the writer raises it at the end of each
	// change. On a hand-made item a string or a number is read as the version token, see [ExplicitVersion].
	AttrVersion = "version"
	// AttrUpdatedAt is the time of the last change in Unix MILLISECONDS, UTC, a number.
	AttrUpdatedAt = "updatedAt"
	// AttrMembers is the number of members after the last change, a number.
	AttrMembers = "members"
	// AttrMode is the mode the writer was told for the segment, "snapshot" or "lookup", a string.
	AttrMode = "mode"
	// AttrLayout is the layout the writer was told for the segment, "keys" or "set", a string.
	AttrLayout = "layout"
	// AttrEpoch is the identity of the item: a random id, a string, that the first write sets and no later write
	// changes (if_not_exists), so an item that is lost and written again has another one. An item written before the
	// attribute existed has none; the next write adds it.
	AttrEpoch = "epoch"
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
	// SKSet is the sort key of the item of the set layout.
	SKSet = "set"
	// SKMember is the sort key of every member item of the keys layout.
	SKMember = "m"
	// SKFingerprint is the sort key of the item that is reserved for the fingerprint of the writer (partition of the
	// metadata item).
	SKFingerprint = "fp"
	// IndexMembers is the name of the sparse global secondary index of the writer: partition [AttrSeg], sort
	// [AttrMID], keys only. A member item of the keys layout is in it, nothing else is. The writer lists a keys segment
	// with it (paged Query), never on the path of an evaluation; the relay needs no access to it.
	IndexMembers = "members_idx"
	// VersionPrefix starts the version token of an explicit version item, see [ExplicitVersion].
	VersionPrefix = "v:"
	// MetaVersionPrefix starts the version token that is made of the metadata of a segment.
	MetaVersionPrefix = "m:"
	// MaxItemBytes is the limit of DynamoDB for the size of an item, 400 KB. A set segment is one item, so this is the
	// limit of its members: about 400 KB divided by the average id length plus about 3 bytes of overhead each.
	MaxItemBytes = 400 * 1024
	// MaxBatchKeys is the most keys one BatchGetItem takes.
	MaxBatchKeys = 100
)

// The limits of DynamoDB on a key, in bytes: a partition key may have 2,048, a sort key 1,024. The id of a member of
// the keys layout is in the partition key after "s1#<segment>#", the longest name being [MaxNameLen].
const (
	maxPartitionKey = 2048
	// MaxNameLen is the longest segment name, as for the other stores.
	MaxNameLen = 64
	numberBase = 10
	numberBits = 64
)

// MaxIDBytes is the longest member id: it fits the partition key after the namespace, the longest segment name and
// the two separators.
const MaxIDBytes = maxPartitionKey - len(Namespace) - MaxNameLen - len("##")

// MaxIndexedIDBytes is the longest member id that the writer puts in the keys layout: the id is also the sort key
// ([AttrMID]) of the index [IndexMembers], and DynamoDB limits the value of a sort key to 1,024 bytes (a partition
// key to 2,048, see "Service, account, and table quotas" in the DynamoDB developer guide). A longer id still reads
// (the lookup uses the partition key only) but cannot be written by the SDK.
const MaxIndexedIDBytes = 1024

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

// CheckID reports why id cannot be the id of a member: it is empty, it is not UTF-8, or it is longer than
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

// CheckIndexedID is [CheckID] with the lower limit of [MaxIndexedIDBytes]: the check of an id that the writer puts in
// the keys layout.
func CheckIndexedID(id string) error {
	err := CheckID(id)
	if err != nil {
		return err
	}

	if len(id) > MaxIndexedIDBytes {
		return fmt.Errorf("%d bytes, at most %d for the keys layout: %w", len(id), MaxIndexedIDBytes, ErrIDTooLong)
	}

	return nil
}

// CheckName reports whether name is a segment name that makes a partition key: 1 to 64 characters of a-z, 0-9, "_"
// and "-" (the names of the segments of the relay).
func CheckName(name string) error {
	if name == "" || len(name) > MaxNameLen {
		return ErrBadName
	}

	for i := range len(name) {
		char := name[i]
		if (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '_' && char != '-' {
			return ErrBadName
		}
	}

	return nil
}

// MetaPK is the partition key of the metadata item and of the set item of a segment, and the value of [AttrSeg] of
// its member items.
func MetaPK(name string) string { return Namespace + "#" + name }

// MemberPK is the partition key of the member item of id in the keys layout, or the error of [CheckID]. The name must
// pass [CheckName]: it has no "#", so the id may hold any character.
func MemberPK(name, id string) (string, error) {
	err := CheckID(id)
	if err != nil {
		return "", err
	}

	return MetaPK(name) + "#" + id, nil
}

// IDOf is the member id of a partition key of the keys layout of the segment name; false for the partition key of
// another item.
func IDOf(name, partition string) (string, bool) {
	return strings.CutPrefix(partition, MetaPK(name)+"#")
}

// SetItemBytes estimates the size of the item of a set segment that holds ids, with the rules of DynamoDB: the length
// of each attribute name and of each value (a string set counts the bytes of its strings). The estimate of a writer
// that compares it with [MaxItemBytes] must leave room for the attributes it adds to the item.
func SetItemBytes(name string, ids []string) int {
	size := len(AttrPK) + len(MetaPK(name)) + len(AttrSK) + len(SKSet) + len(AttrIDs)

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
	// Layout is "keys", "set" or empty.
	Layout string
	// Pending is the mark of an unannounced change, empty for none.
	Pending string
	// Epoch is the identity of the item (see [AttrEpoch]); empty for an item that has none, or one of the wrong kind.
	Epoch string
	// Ignored are the informational attributes (mode, layout, pending) that have the wrong kind and were read as
	// absent; empty for an item that is well formed.
	Ignored []string
	// Version grows by one for each change; 0 for an item that has none.
	Version int64
	// Members is the number of members; it counts only when HasMembers is true.
	Members int64
	// HasMembers says that the item has a count.
	HasMembers bool
}

// HasVersion reports whether the writer announced a change: a hand-made item holds neither version nor time.
func (m *Meta) HasVersion() bool { return m.Version != 0 || !m.UpdatedAt.IsZero() }

// Token is the version token of the segment that follows its metadata: the version and the time of the change as one
// opaque string, so an item that is deleted and written again with the same counter is still a change.
func (m *Meta) Token() string {
	token := MetaVersionPrefix + strconv.FormatInt(m.Version, numberBase)
	if !m.UpdatedAt.IsZero() {
		token += ":" + m.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}

	return token
}

// DecodeMeta reads a metadata item. The version, the time of the change and the count decide whether the item is
// readable: one of them of the wrong kind, a number that is not a whole number, or a negative version or count is
// [ErrBadMeta]. The informational attributes (mode, layout and pending) never do: one that is a number is ignored, as
// if it were absent, and its name is in [Meta.Ignored], so that the caller can report it. A pending mark of the wrong
// kind is therefore not a pending change.
func DecodeMeta(raw Raw) (Meta, error) {
	var meta Meta

	version, err := whole(raw, AttrVersion)
	if err != nil {
		return Meta{}, err
	}

	updated, err := whole(raw, AttrUpdatedAt)
	if err != nil {
		return Meta{}, err
	}

	members, err := whole(raw, AttrMembers)
	if err != nil {
		return Meta{}, err
	}

	meta.Version, meta.Members = version, members

	if _, has := raw.N[AttrMembers]; has {
		meta.HasMembers = true
	}

	if _, has := raw.N[AttrUpdatedAt]; has {
		meta.UpdatedAt = time.UnixMilli(updated).UTC()
	}

	for _, attr := range []string{AttrMode, AttrLayout, AttrPending} {
		if _, isNumber := raw.N[attr]; isNumber {
			meta.Ignored = append(meta.Ignored, attr)
		}
	}

	if !slices.Contains(meta.Ignored, AttrMode) {
		meta.Mode = raw.S[AttrMode]
	}

	if !slices.Contains(meta.Ignored, AttrLayout) {
		meta.Layout = raw.S[AttrLayout]
	}

	meta.Epoch = raw.S[AttrEpoch]

	if !slices.Contains(meta.Ignored, AttrPending) {
		meta.Pending = raw.S[AttrPending]
	}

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

	val, err := strconv.ParseInt(text, numberBase, numberBits)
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
