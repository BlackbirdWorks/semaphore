package redisproto

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// The names of the fields of the metadata hash of a segment. The SDK writes them after a change; a reader that
// wants to learn of a change decodes them with [DecodeMeta].
const (
	// MetaFormat is the current metadata format version that readers and writers support.
	MetaFormat = segment.MetaFormat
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
	// MetaFieldFormat is the metadata format version as a canonical positive base-10 integer ("1"). Missing means 1.
	MetaFieldFormat = "format"
	// MetaFieldNormalize is the writer's id normalization setting ("none" or "trimLower"), a hint for observability.
	MetaFieldNormalize = "normalize"
	// MetaFieldMaxIDBytes is the writer's maximum normalized id length in bytes, a hint for observability.
	MetaFieldMaxIDBytes = "maxIdBytes"
	// MetaFieldWriter is the SDK version string of the writer, for people only.
	MetaFieldWriter = "writer"
)

// requiredMetaFields is how many fields a metadata hash must have: all but the count of members.
const requiredMetaFields = 4

// metaPairWidth is the items of a name and its value in the list that [DecodeMeta] reads.
const metaPairWidth = 2

// decimalBase is the base used to parse integer metadata fields.
const decimalBase = 10

// ErrBadMeta is returned for a metadata hash that cannot be read: a missing or malformed field.
var ErrBadMeta = errors.New("the segment metadata is malformed")

// ErrUnsupportedFormat is returned when a metadata hash carries a format value other than "1".
var ErrUnsupportedFormat = segment.ErrUnsupportedFormat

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
	// Normalize is the writer's id normalization setting ("none" or "trimLower"); empty when absent.
	Normalize string
	// Writer is the writer's SDK version string; empty when absent.
	Writer string
	// Version grows by one for each change: a reader that sees a larger value than the one it holds knows the members
	// changed.
	Version int64
	// Members is the number of members after the last change; it counts only when HasMembers is true.
	Members int64
	// Format is 0 when absent (or non-integer invalid), 1 when explicitly "1", and >1 for a higher integer format.
	Format int
	// MaxIDBytes is the writer's maximum id length in bytes; it counts only when HasMaxIDBytes is true.
	MaxIDBytes int
	// HasMembers says that the hash has a count: a change that could not count the members (a huge keys layout
	// segment) leaves the field out.
	HasMembers bool
	// HasMaxIDBytes says that the hash carried a valid non-negative integer maxIdBytes hint.
	HasMaxIDBytes bool
	// FormatUnsupported is true when format was present and not canonical "1".
	FormatUnsupported bool
}

// MetaReply is a metadata hash that [DecodeMetaReply] read.
type MetaReply struct {
	// Meta is what the SDK records after a change.
	Meta Meta
	// Pending is true when the hash has the pending field: a change that is begun and not yet announced.
	Pending bool
}

// EffectiveFormat returns the format number, treating an absent format as [MetaFormat].
func (m *Meta) EffectiveFormat() int {
	if !m.FormatUnsupported && m.Format == 0 {
		return MetaFormat
	}

	return m.Format
}

// FormatLabel returns a safe display label for the format: digits for a positive format, or "invalid".
// It never echoes arbitrary store text.
func (m *Meta) FormatLabel() string {
	if m.FormatUnsupported && m.Format <= 0 {
		return "invalid"
	}

	return strconv.Itoa(m.EffectiveFormat())
}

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

// DecodeMeta reads the reply of HGETALL of a metadata key as a flat list of names and values (the shape of a RESP2
// reply; a RESP3 map is flattened the same way). Fields it does not know are ignored; an unsupported format returns
// [ErrUnsupportedFormat] before checking format-1 required fields; a missing or malformed required field is
// [ErrBadMeta].
func DecodeMeta(pairs []string) (Meta, error) {
	if len(pairs)%metaPairWidth != 0 {
		return Meta{}, fmt.Errorf("%w: odd number of items", ErrBadMeta)
	}

	meta, err := checkFormat(pairs)
	if err != nil {
		return meta, err
	}

	seen := map[string]bool{}

	for i := 0; i < len(pairs); i += metaPairWidth {
		name, value := pairs[i], pairs[i+1]

		required, fieldErr := applyMetaField(&meta, name, value)
		if fieldErr != nil {
			return Meta{}, fieldErr
		}

		if required {
			seen[name] = true
		}
	}

	reqErr := checkRequiredMeta(seen)
	if reqErr != nil {
		return Meta{}, reqErr
	}

	return meta, nil
}

// MetaReadFields are the fields that a reader asks of the metadata hash, in the order of the reply that
// [DecodeMetaReply] reads: the format-1 fields, pending, format, and the optional writer hint fields.
func MetaReadFields() []string {
	return []string{
		MetaFieldVersion, MetaFieldUpdatedAt, MetaFieldMembers, MetaFieldLayout, MetaFieldMode, MetaFieldPending,
		MetaFieldFormat, MetaFieldNormalize, MetaFieldMaxIDBytes, MetaFieldWriter,
	}
}

// DecodeMetaReply reads the reply of HMGET of the fields of [MetaReadFields]: one value for each field, present
// says which of them the hash has. A hash that has none of them is absent (found is false, no error); one that has
// an unsupported format returns the partial [MetaReply] (with Format, FormatUnsupported, and Pending), found true,
// and [ErrUnsupportedFormat]; one that has some fields and cannot be decoded is [ErrBadMeta]. A hash with only the
// pending mark is found, with a zero Meta: a segment that is written for the first time.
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
		if errors.Is(err, ErrUnsupportedFormat) {
			return MetaReply{Meta: meta, Pending: pending}, true, err
		}

		return MetaReply{}, false, err
	}

	return MetaReply{Meta: meta, Pending: pending}, true, nil
}

// checkFormat inspects MetaFieldFormat before any format-1 required field check so a format-2 record that lacks
// format-1 fields is classified as [ErrUnsupportedFormat] rather than [ErrBadMeta].
func checkFormat(pairs []string) (Meta, error) {
	var meta Meta

	for i := 0; i < len(pairs); i += metaPairWidth {
		if pairs[i] != MetaFieldFormat {
			continue
		}

		parsed, unsupported := parseFormat(pairs[i+1])
		if unsupported {
			meta.Format = parsed
			meta.FormatUnsupported = true

			return meta, fmt.Errorf("%w: format %s", ErrUnsupportedFormat, meta.FormatLabel())
		}

		meta.Format = parsed
	}

	return meta, nil
}

func applyMetaField(meta *Meta, name, value string) (bool, error) {
	var err error

	switch name {
	case MetaFieldVersion:
		meta.Version, err = strconv.ParseInt(value, decimalBase, 64)
	case MetaFieldMembers:
		meta.Members, err = strconv.ParseInt(value, decimalBase, 64)
		meta.HasMembers = true
	case MetaFieldUpdatedAt:
		meta.UpdatedAt, err = time.Parse(time.RFC3339Nano, value)
		meta.UpdatedAt = meta.UpdatedAt.UTC()
	case MetaFieldLayout:
		meta.Layout = value
	case MetaFieldMode:
		meta.Mode = value
	default:
		applyMetaHint(meta, name, value)

		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("%w: field %s", ErrBadMeta, name)
	}

	return true, nil
}

func applyMetaHint(meta *Meta, name, value string) {
	switch name {
	case MetaFieldEpoch:
		meta.Epoch = value
	case MetaFieldNormalize:
		meta.Normalize = value
	case MetaFieldWriter:
		meta.Writer = value
	case MetaFieldMaxIDBytes:
		if parsed, ok := parseNonNegativeCanonical(value); ok {
			meta.MaxIDBytes = parsed
			meta.HasMaxIDBytes = true
		}
	default:
		// Format was validated in checkFormat; unknown fields are ignored per contract v1.
	}
}

func checkRequiredMeta(seen map[string]bool) error {
	required := len(seen)
	if seen[MetaFieldMembers] {
		required--
	}

	if required != requiredMetaFields {
		return fmt.Errorf("%w: %d of %d required fields", ErrBadMeta, required, requiredMetaFields)
	}

	return nil
}

// parseFormat accepts only canonical positive base-10 integers ("1", "2", ...).
// It returns (format, unsupported): (1, false) for "1", (n, true) for other canonical integers, and (0, true) for
// anything malformed or overflowing.
func parseFormat(raw string) (int, bool) {
	if raw == "" || raw[0] == '0' {
		return 0, true
	}

	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, true
		}
	}

	val, err := strconv.Atoi(raw)
	if err != nil {
		return 0, true
	}

	if val == MetaFormat {
		return val, false
	}

	return val, true
}

func parseNonNegativeCanonical(raw string) (int, bool) {
	if raw == "" {
		return 0, false
	}

	if len(raw) > 1 && raw[0] == '0' {
		return 0, false
	}

	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}

	val, err := strconv.Atoi(raw)
	if err != nil || val < 0 {
		return 0, false
	}

	return val, true
}
