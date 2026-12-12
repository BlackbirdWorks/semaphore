package redisproto

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

// The names of the fields of the metadata hash of a segment. The SDK writes them after a change; a reader that
// wants to learn of a change decodes them with [DecodeMeta].
const (
	// MetaFieldVersion is a counter that grows by one for each change that the SDK made.
	MetaFieldVersion = "version"
	// MetaFieldUpdatedAt is the time of the last change, UTC, RFC 3339.
	MetaFieldUpdatedAt = "updatedAt"
	// MetaFieldMembers is the number of members after the last change.
	MetaFieldMembers = "members"
	// MetaFieldLayout is the layout of the segment, "set" or "keys".
	MetaFieldLayout = "layout"
	// MetaFieldMode is the mode of the segment, "snapshot" or "lookup".
	MetaFieldMode = "mode"
	// MetaFieldPending is the id of a change that the SDK has begun and not yet announced; it is removed when the
	// announcement is done. A reader ignores it.
	MetaFieldPending = "pending"
	// MetaFieldEpoch is the identity of the record: a random id that the first write of the record sets and no later
	// write changes. A record that is lost and created again has another one, so a reader that kept something about the
	// record (the CLI keeps a stamp of the source it imported) can tell the new record from the old. A record written
	// before the field existed has none; the next write of the SDK adds it. A reader that does not need it ignores it.
	MetaFieldEpoch = "epoch"
)

// ErrBadMeta is returned for a metadata hash that cannot be read: a missing or malformed field.
var ErrBadMeta = errors.New("the segment metadata is malformed")

// MetaKey is the key of the metadata hash of a segment: <prefix>{<name>}:meta. An empty prefix means
// [DefaultKeyPrefix]. The name is the hash tag, as in the default key of a set, so the metadata of a segment that
// uses the default key lands in the cluster slot of the set. For the keys layout the key is outside the prefix of the
// member keys (<prefix><name>:), so it is never taken for a member.
func MetaKey(prefix, name string) string {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}

	return prefix + "{" + name + "}:meta"
}

// Meta is what the SDK records about a segment after every change.
type Meta struct {
	// UpdatedAt is the time of the last change, in UTC.
	UpdatedAt time.Time
	// Layout is "set" or "keys".
	Layout string
	// Mode is "snapshot" or "lookup".
	Mode string
	// Epoch is the identity of the record (see [MetaFieldEpoch]); empty for a record that has none.
	Epoch string
	// Version grows by one for each change: a reader that sees a larger value than the one it holds knows the members
	// changed.
	Version int64
	// Members is the number of members after the last change; it counts only when HasMembers is true.
	Members int64
	// HasMembers says that the hash has a count: a change that could not count the members (a huge keys layout
	// segment) leaves the field out.
	HasMembers bool
}

// DecodeMeta reads the reply of HGETALL of a metadata key as a flat list of names and values (the shape of a RESP2
// reply; a RESP3 map is flattened the same way). Fields it does not know are ignored; a missing or malformed one is
// [ErrBadMeta].
func DecodeMeta(pairs []string) (Meta, error) {
	var (
		meta Meta
		seen int
	)

	if len(pairs)%2 != 0 {
		return Meta{}, fmt.Errorf("%w: odd number of items", ErrBadMeta)
	}

	for i := 0; i < len(pairs); i += 2 {
		name, value := pairs[i], pairs[i+1]

		var err error

		switch name {
		case MetaFieldVersion:
			meta.Version, err = strconv.ParseInt(value, 10, 64)
		case MetaFieldMembers:
			meta.Members, err = strconv.ParseInt(value, 10, 64)
			meta.HasMembers = true
		case MetaFieldUpdatedAt:
			meta.UpdatedAt, err = time.Parse(time.RFC3339Nano, value)
			meta.UpdatedAt = meta.UpdatedAt.UTC()
		case MetaFieldLayout:
			meta.Layout = value
		case MetaFieldMode:
			meta.Mode = value
		case MetaFieldEpoch:
			meta.Epoch = value

			continue // not one of the required fields
		default:
			continue
		}

		if err != nil {
			return Meta{}, fmt.Errorf("%w: field %s", ErrBadMeta, name)
		}

		seen++
	}

	if seen-btoi(meta.HasMembers) != requiredMetaFields {
		return Meta{}, fmt.Errorf(
			"%w: %d of %d required fields",
			ErrBadMeta,
			seen-btoi(meta.HasMembers),
			requiredMetaFields,
		)
	}

	return meta, nil
}

// requiredMetaFields is how many fields a metadata hash must have: all but the count of members.
const requiredMetaFields = 4

func btoi(on bool) int {
	if on {
		return 1
	}

	return 0
}

// MetaReadFields are the fields that a reader asks of the metadata hash, in the order of the reply that
// [DecodeMetaReply] reads: the five that [DecodeMeta] needs and [MetaFieldPending].
func MetaReadFields() []string {
	return []string{
		MetaFieldVersion, MetaFieldUpdatedAt, MetaFieldMembers, MetaFieldLayout, MetaFieldMode, MetaFieldPending,
	}
}

// MetaReply is a metadata hash that [DecodeMetaReply] read.
type MetaReply struct {
	// Meta is what the SDK records after a change.
	Meta Meta
	// Pending is true when the hash has the pending field: a change that is begun and not yet announced.
	Pending bool
}

// metaPairWidth is the items of a name and its value in the list that [DecodeMeta] reads.
const metaPairWidth = 2

// DecodeMetaReply reads the reply of HMGET of the fields of [MetaReadFields]: one value for each field, present
// says which of them the hash has. A hash that has none of them is absent (found is false, no error); one that has
// some and cannot be decoded is [ErrBadMeta]. A hash with only the pending mark is found, with a zero Meta: a segment
// that is written for the first time.
func DecodeMetaReply(values []string, present []bool) (MetaReply, bool, error) {
	fields := MetaReadFields()
	if len(values) != len(fields) || len(present) != len(fields) {
		return MetaReply{}, false, fmt.Errorf("%w: %d values", ErrBadMeta, len(values))
	}

	pairs := make([]string, 0, metaPairWidth*len(fields))
	pending := false

	for i, name := range fields {
		if !present[i] {
			continue
		}

		if name == MetaFieldPending {
			pending = true

			continue
		}

		pairs = append(pairs, name, values[i])
	}

	if len(pairs) == 0 {
		// a hash with only the pending mark is a segment that is written for the first time: nothing is announced yet
		return MetaReply{Pending: pending}, pending, nil
	}

	meta, err := DecodeMeta(pairs)
	if err != nil {
		return MetaReply{}, false, err
	}

	return MetaReply{Meta: meta, Pending: pending}, true, nil
}
